<?php

namespace app\admin\controller;

use app\admin\service\SupplyChainService;
use think\Db;
use think\facade\Request;

/**
 * 供应链分析模块（V1，仅后端）。
 *
 * 职责边界：
 *   Controller 只负责参数接收、调用 Service、返回 JSON；
 *   不写复杂业务与 SQL（统计口径统一在 app\admin\service\SupplyChainService 中实现）。
 *
 * 权限：
 * 本模块不设置独立 group_id / username 白名单。
 * 统一交由 Common::initialize() 和 CRM 现有 auth_rule/auth_group 权限体系控制。
 * 用户能否看到/访问"供应链管理 → 供应链分析"，由后台现有权限管理配置决定。
 * 供应商排行导出额外按 P2 主动校验 SupplyChain/index 页面访问权限。
 */
class SupplyChain extends Common
{
    /** XLSX 工作表最大行数（含表头），超出时明确失败，禁止静默截断。 */
    const SUPPLIER_RANK_XLSX_MAX_ROWS = 1048576;

    public function initialize()
    {
        parent::initialize();
    }

    // =========================================================
    // 页面方法（本阶段只做后端，不产出前端模板；模板由后续阶段补充）
    // =========================================================

    /**
     * 供应链分析首页。
     */
    public function index()
    {
        return $this->fetch();
    }

    /**
     * 产品排行页面。
     */
    public function productRank()
    {
        return $this->fetch();
    }

    /**
     * 供应商排行页面。
     */
    public function supplierRank()
    {
        return $this->fetch();
    }

    /**
     * 产品-供应商详情页面（给定产品，查看其供应商拆分）。
     */
    public function productSupplierDetail()
    {
        return $this->fetch();
    }

    // =========================================================
    // Ajax 数据接口
    // =========================================================

    /**
     * 产品排行数据（按规范化 product_name 分组）。
     */
    public function getProductRankData()
    {
        try {
            $params = $this->collectCommonParams();

            $service = new SupplyChainService();
            $result = $service->getProductRank($params);

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $result['list'],
                'count' => $result['total'],
                'summary' => $result['summary'],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[SupplyChain] getProductRankData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '获取供应链统计数据失败',
                'data' => [],
                'count' => 0,
                'summary' => [],
            ]);
        }
    }

    /**
     * 供应商排行数据（按 supplier_id 分组）。
     */
    public function getSupplierRankData()
    {
        try {
            $params = $this->collectCommonParams();

            $service = new SupplyChainService();
            $result = $service->getSupplierRank($params);

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $result['list'],
                'count' => $result['total'],
                'summary' => $result['summary'],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[SupplyChain] getSupplierRankData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '获取供应链统计数据失败',
                'data' => [],
                'count' => 0,
                'summary' => [],
            ]);
        }
    }

    /**
     * 产品-供应商详情数据：给定 product_name，按 supplier_id 拆分展示该产品对应的供应商明细。
     *
     * 注意：product_name 为空代表"未分类产品"分组，仅用于排行页的统计展示，
     * 不允许作为详情下钻对象，此处必须拒绝并返回参数错误。
     */
    public function getProductSupplierDetailData()
    {
        $productName = trim((string)Request::param('product_name', ''));
        if ($productName === '') {
            return json(['code' => -200, 'msg' => 'product_name 不能为空', 'data' => [], 'count' => 0, 'summary' => []]);
        }

        try {
            $params = $this->collectCommonParams();

            $service = new SupplyChainService();
            $result = $service->getSupplierBreakdownByProductName($productName, $params);

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $result['list'],
                'count' => $result['total'],
                'summary' => $result['summary'],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[SupplyChain] getProductSupplierDetailData failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '获取供应链统计数据失败',
                'data' => [],
                'count' => 0,
                'summary' => [],
            ]);
        }
    }

    /**
     * 供应商下的产品明细：给定 supplier_id，按规范化 product_name 合并拆分展示该供应商对应的产品明细
     * （用于供应商排行页的下钻查看）。
     *
     * 注意：supplier_id 为空代表"未分类供应商"分组，仅用于排行页的统计展示，
     * 不允许作为详情下钻对象，此处必须拒绝并返回参数错误。
     */
    public function getSupplierProducts()
    {
        $supplierId = trim((string)Request::param('supplier_id', ''));
        if ($supplierId === '') {
            return json(['code' => -200, 'msg' => 'supplier_id 不能为空', 'data' => [], 'count' => 0, 'summary' => []]);
        }

        try {
            $params = $this->collectCommonParams();

            $service = new SupplyChainService();
            $result = $service->getProductBreakdownBySupplier($supplierId, $params);

            return json([
                'code' => 0,
                'msg' => '获取成功',
                'data' => $result['list'],
                'count' => $result['total'],
                'summary' => $result['summary'],
            ]);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[SupplyChain] getSupplierProducts failed: ' . $e->getMessage());
            return json([
                'code' => 500,
                'msg' => '获取供应链统计数据失败',
                'data' => [],
                'count' => 0,
                'summary' => [],
            ]);
        }
    }

    /**
     * 导出产品排行榜全量数据为真正的 XLSX 文件（6列：排名、产品名称、单数、销量、销售额、利润）。
     *
     * 与 getProductRankData() 职责分离：本方法返回文件流或 JSON 错误，不改变原分页 JSON 接口。
     * 权限（P2）：复用供应链分析页面访问权限（动态查询 SupplyChain/index 节点，不写死 ID）。
     */
    public function exportProductRank()
    {
        $startedAt = microtime(true);
        $tmpFile = null;

        try {
            // 权限校验必须发生在全量统计与 Excel 生成之前
            if (!$this->canExportSupplierRank()) {
                return json([
                    'code' => 403,
                    'msg' => '您没有供应链分析导出权限。',
                ]);
            }

            if (
                !class_exists('\PhpOffice\PhpSpreadsheet\Spreadsheet')
                || !class_exists('\PhpOffice\PhpSpreadsheet\Writer\Xlsx')
            ) {
                return json([
                    'code' => 500,
                    'msg' => '导出失败：系统缺少 PhpSpreadsheet 依赖，请先安装后再导出',
                ]);
            }

            $params = $this->collectCommonParams();
            // 服务端强制取消分页，导出完整排序结果
            $params['page'] = 1;
            $params['limit'] = 0;

            $statStartedAt = microtime(true);
            $service = new SupplyChainService();
            $result = $service->getProductRank($params);
            $statElapsedMs = (int)round((microtime(true) - $statStartedAt) * 1000);

            $list = isset($result['list']) && is_array($result['list']) ? array_values($result['list']) : [];
            $total = isset($result['total']) ? (int)$result['total'] : count($list);

            if ($total <= 0 || empty($list)) {
                return json([
                    'code' => 404,
                    'msg' => '当前筛选条件下暂无可导出的数据。',
                ]);
            }

            // 校验全量结果完整性，禁止静默漏行后提示导出成功
            if (count($list) !== $total) {
                \think\facade\Log::error(sprintf(
                    '[SupplyChain] exportProductRank incomplete result: list_count=%d total=%d',
                    count($list),
                    $total
                ));
                return json([
                    'code' => 500,
                    'msg' => '导出失败：获取到的产品排行数据不完整，请稍后重试。',
                ]);
            }

            // 含表头总行数不可超过 XLSX 格式上限；超出必须明确失败
            if (($total + 1) > self::SUPPLIER_RANK_XLSX_MAX_ROWS) {
                \think\facade\Log::error('[SupplyChain] exportProductRank row limit exceeded: total=' . $total);
                return json([
                    'code' => 500,
                    'msg' => '导出失败：数据行数超出 Excel 可支持范围，请缩小筛选条件后重试。',
                ]);
            }

            $buildStartedAt = microtime(true);
            $spreadsheet = $this->buildProductRankSpreadsheet($list);
            $tmpFile = $this->createSecureTempFilePath('scpr_');
            if ($tmpFile === '') {
                $spreadsheet->disconnectWorksheets();
                unset($spreadsheet);
                return json([
                    'code' => 500,
                    'msg' => '导出失败：无法创建临时文件。',
                ]);
            }

            // 临时文件创建成功后立即注册 shutdown 兜底清理，覆盖 Writer::save() 及后续输出阶段
            $this->registerSupplierRankTempFileCleanup($tmpFile);

            $writer = null;
            try {
                $writer = new \PhpOffice\PhpSpreadsheet\Writer\Xlsx($spreadsheet);
                $writer->save($tmpFile);
            } finally {
                $spreadsheet->disconnectWorksheets();
                unset($spreadsheet, $writer);
            }

            $buildElapsedMs = (int)round((microtime(true) - $buildStartedAt) * 1000);
            clearstatcache(true, $tmpFile);
            $fileSize = (is_file($tmpFile) && is_readable($tmpFile)) ? (int)@filesize($tmpFile) : 0;
            if ($fileSize <= 0) {
                return json([
                    'code' => 500,
                    'msg' => '导出失败：生成文件为空。',
                ]);
            }

            $peakMemory = function_exists('memory_get_peak_usage') ? memory_get_peak_usage(true) : 0;
            $totalElapsedMs = (int)round((microtime(true) - $startedAt) * 1000);
            \think\facade\Log::info(sprintf(
                '[SupplyChain] exportProductRank ok rows=%d total=%d stat_ms=%d build_ms=%d total_ms=%d size=%d peak_mem=%d',
                count($list),
                $total,
                $statElapsedMs,
                $buildElapsedMs,
                $totalElapsedMs,
                $fileSize,
                $peakMemory
            ));

            $this->outputRankXlsxFile($tmpFile, '产品排行', 'product_rank');
            // outputRankXlsxFile 成功路径会在 exit 前自行删除临时文件；
            // 若未退出则由下方 finally 兜底清理。
            return null;
        } catch (\Throwable $e) {
            \think\facade\Log::error('[SupplyChain] exportProductRank failed: ' . $e->getMessage());
            // 已开始输出文件流或响应头已发送时，禁止再拼接 JSON 污染下载内容
            if (headers_sent()) {
                exit;
            }
            return json([
                'code' => 500,
                'msg' => '导出失败，请稍后重试。',
            ]);
        } finally {
            if (is_string($tmpFile) && $tmpFile !== '' && is_file($tmpFile)) {
                @unlink($tmpFile);
            }
        }
    }

    /**
     * 导出供应商排行榜全量数据为真正的 XLSX 文件。
     *
     * 与 getSupplierRankData() 职责分离：本方法返回文件流或 JSON 错误，不改变原分页 JSON 接口。
     * 权限（P2）：复用供应链分析页面访问权限（动态查询 SupplyChain/index 节点，不写死 ID）。
     */
    public function exportSupplierRank()
    {
        $startedAt = microtime(true);
        $tmpFile = null;

        try {
            // 权限校验必须发生在全量统计与 Excel 生成之前
            if (!$this->canExportSupplierRank()) {
                return json([
                    'code' => 403,
                    'msg' => '您没有供应链分析导出权限。',
                ]);
            }

            if (
                !class_exists('\PhpOffice\PhpSpreadsheet\Spreadsheet')
                || !class_exists('\PhpOffice\PhpSpreadsheet\Writer\Xlsx')
            ) {
                return json([
                    'code' => 500,
                    'msg' => '导出失败：系统缺少 PhpSpreadsheet 依赖，请先安装后再导出',
                ]);
            }

            $params = $this->collectCommonParams();
            // 服务端强制取消分页，导出完整排序结果
            $params['page'] = 1;
            $params['limit'] = 0;

            $statStartedAt = microtime(true);
            $service = new SupplyChainService();
            $result = $service->getSupplierRank($params);
            $statElapsedMs = (int)round((microtime(true) - $statStartedAt) * 1000);

            $list = isset($result['list']) && is_array($result['list']) ? array_values($result['list']) : [];
            $total = isset($result['total']) ? (int)$result['total'] : count($list);

            if ($total <= 0 || empty($list)) {
                return json([
                    'code' => 404,
                    'msg' => '当前筛选条件下暂无可导出的数据。',
                ]);
            }

            // 含表头总行数不可超过 XLSX 格式上限；超出必须明确失败
            if (($total + 1) > self::SUPPLIER_RANK_XLSX_MAX_ROWS) {
                \think\facade\Log::error('[SupplyChain] exportSupplierRank row limit exceeded: total=' . $total);
                return json([
                    'code' => 500,
                    'msg' => '导出失败：数据行数超出 Excel 可支持范围，请缩小筛选条件后重试。',
                ]);
            }

            $buildStartedAt = microtime(true);
            $spreadsheet = $this->buildSupplierRankSpreadsheet($list);
            $tmpFile = $this->createSecureTempFilePath('scsr_');
            if ($tmpFile === '') {
                $spreadsheet->disconnectWorksheets();
                unset($spreadsheet);
                return json([
                    'code' => 500,
                    'msg' => '导出失败：无法创建临时文件。',
                ]);
            }

            // 临时文件创建成功后立即注册 shutdown 兜底清理，覆盖 Writer::save() 及后续输出阶段
            $this->registerSupplierRankTempFileCleanup($tmpFile);

            $writer = null;
            try {
                $writer = new \PhpOffice\PhpSpreadsheet\Writer\Xlsx($spreadsheet);
                $writer->save($tmpFile);
            } finally {
                $spreadsheet->disconnectWorksheets();
                unset($spreadsheet, $writer);
            }

            $buildElapsedMs = (int)round((microtime(true) - $buildStartedAt) * 1000);
            $fileSize = is_file($tmpFile) ? (int)filesize($tmpFile) : 0;
            if ($fileSize <= 0) {
                return json([
                    'code' => 500,
                    'msg' => '导出失败：生成文件为空。',
                ]);
            }

            $peakMemory = function_exists('memory_get_peak_usage') ? memory_get_peak_usage(true) : 0;
            $totalElapsedMs = (int)round((microtime(true) - $startedAt) * 1000);
            \think\facade\Log::info(sprintf(
                '[SupplyChain] exportSupplierRank ok rows=%d total=%d stat_ms=%d build_ms=%d total_ms=%d size=%d peak_mem=%d',
                count($list),
                $total,
                $statElapsedMs,
                $buildElapsedMs,
                $totalElapsedMs,
                $fileSize,
                $peakMemory
            ));

            $this->outputRankXlsxFile($tmpFile, '供应商排行', 'supplier_rank');
            // outputRankXlsxFile 成功路径会在 exit 前自行删除临时文件；
            // 若未退出则由下方 finally 兜底清理。
            return null;
        } catch (\Throwable $e) {
            \think\facade\Log::error('[SupplyChain] exportSupplierRank failed: ' . $e->getMessage());
            // 已开始输出文件流或响应头已发送时，禁止再拼接 JSON 污染下载内容
            if (headers_sent()) {
                exit;
            }
            return json([
                'code' => 500,
                'msg' => '导出失败，请稍后重试。',
            ]);
        } finally {
            if (is_string($tmpFile) && $tmpFile !== '' && is_file($tmpFile)) {
                @unlink($tmpFile);
            }
        }
    }

    /**
     * 导出全部供应商及对应产品明细联合 Excel（单工作表 12 列）。
     *
     * 独立于 exportSupplierRank / exportProductRank；不循环下钻；
     * 权限（P2）复用 canExportSupplierRank()；临时文件前缀 scspd_。
     */
    public function exportSupplierProductDetailRank()
    {
        $startedAt = microtime(true);
        $tmpFile = null;

        try {
            if (!$this->canExportSupplierRank()) {
                return json([
                    'code' => 403,
                    'msg' => '您没有供应链分析导出权限。',
                ]);
            }

            if (
                !class_exists('\PhpOffice\PhpSpreadsheet\Spreadsheet')
                || !class_exists('\PhpOffice\PhpSpreadsheet\Writer\Xlsx')
            ) {
                return json([
                    'code' => 500,
                    'msg' => '导出失败：系统缺少 PhpSpreadsheet 依赖，请先安装后再导出',
                ]);
            }

            $params = $this->collectCommonParams();
            // 仅本接口扩展读取中间已生效排序；不改 collectCommonParams 以免影响其它接口
            $params['mid_sort_field'] = (string)Request::param('mid_sort_field', 'profit');
            $params['mid_sort_order'] = (string)Request::param('mid_sort_order', 'desc');
            $params['page'] = 1;
            $params['limit'] = 0;

            $statStartedAt = microtime(true);
            $service = new SupplyChainService();
            $result = $service->getSupplierProductDetailRank($params);
            $statElapsedMs = (int)round((microtime(true) - $statStartedAt) * 1000);

            $suppliers = isset($result['suppliers']) && is_array($result['suppliers'])
                ? array_values($result['suppliers'])
                : [];
            $totalSuppliers = isset($result['total_suppliers'])
                ? (int)$result['total_suppliers']
                : count($suppliers);
            $totalDetails = isset($result['total_details']) ? (int)$result['total_details'] : 0;
            $emptyProductRows = isset($result['empty_product_supplier_rows'])
                ? (int)$result['empty_product_supplier_rows']
                : 0;
            $allocatedRows = isset($result['allocated_rows']) ? (int)$result['allocated_rows'] : 0;

            if ($totalSuppliers <= 0 || empty($suppliers) || $totalDetails <= 0) {
                return json([
                    'code' => 404,
                    'msg' => '当前筛选条件下暂无可导出的数据。',
                ]);
            }

            // 生产运行时完整性校验：基于本次唯一一批聚合结果，禁止再调 getSupplierRank / 逐家下钻
            $integrityError = $this->validateSupplierProductDetailIntegrity(
                $suppliers,
                $totalSuppliers,
                $totalDetails,
                $emptyProductRows
            );
            if ($integrityError !== '') {
                \think\facade\Log::error(
                    '[SupplyChain] exportSupplierProductDetailRank integrity failed: ' . $integrityError
                );
                return json([
                    'code' => 500,
                    'msg' => '导出失败：供应商与产品对应关系校验未通过，请稍后重试。',
                ]);
            }

            $expectedDataRows = $totalDetails + $emptyProductRows;
            if (($expectedDataRows + 1) > self::SUPPLIER_RANK_XLSX_MAX_ROWS) {
                \think\facade\Log::error(
                    '[SupplyChain] exportSupplierProductDetailRank row limit exceeded: rows=' . $expectedDataRows
                );
                return json([
                    'code' => 500,
                    'msg' => '导出失败：数据行数超出 Excel 可支持范围，请缩小筛选条件后重试。',
                ]);
            }

            $buildStartedAt = microtime(true);
            $spreadsheet = $this->buildSupplierProductDetailSpreadsheet($suppliers);
            $tmpFile = $this->createSecureTempFilePath('scspd_');
            if ($tmpFile === '') {
                $spreadsheet->disconnectWorksheets();
                unset($spreadsheet);
                return json([
                    'code' => 500,
                    'msg' => '导出失败：无法创建临时文件。',
                ]);
            }

            $this->registerSupplierRankTempFileCleanup($tmpFile);

            $writer = null;
            try {
                $writer = new \PhpOffice\PhpSpreadsheet\Writer\Xlsx($spreadsheet);
                $writer->save($tmpFile);
            } finally {
                $spreadsheet->disconnectWorksheets();
                unset($spreadsheet, $writer);
            }

            $buildElapsedMs = (int)round((microtime(true) - $buildStartedAt) * 1000);
            clearstatcache(true, $tmpFile);
            $fileSize = (is_file($tmpFile) && is_readable($tmpFile)) ? (int)@filesize($tmpFile) : 0;
            if ($fileSize <= 0) {
                return json([
                    'code' => 500,
                    'msg' => '导出失败：生成文件为空。',
                ]);
            }

            $peakMemory = function_exists('memory_get_peak_usage') ? memory_get_peak_usage(true) : 0;
            $totalElapsedMs = (int)round((microtime(true) - $startedAt) * 1000);
            \think\facade\Log::info(sprintf(
                '[SupplyChain] exportSupplierProductDetailRank ok supplier_count=%d detail_count=%d allocated_rows=%d empty_product_supplier_rows=%d stat_ms=%d build_ms=%d total_ms=%d size=%d peak_mem=%d',
                $totalSuppliers,
                $totalDetails,
                $allocatedRows,
                $emptyProductRows,
                $statElapsedMs,
                $buildElapsedMs,
                $totalElapsedMs,
                $fileSize,
                $peakMemory
            ));

            $this->outputRankXlsxFile(
                $tmpFile,
                '供应商及产品明细排行',
                'supplier_product_detail_rank'
            );
            return null;
        } catch (\Throwable $e) {
            \think\facade\Log::error(
                '[SupplyChain] exportSupplierProductDetailRank failed: ' . $e->getMessage()
            );
            if (headers_sent()) {
                exit;
            }
            return json([
                'code' => 500,
                'msg' => '导出失败，请稍后重试。',
            ]);
        } finally {
            if (is_string($tmpFile) && $tmpFile !== '' && is_file($tmpFile)) {
                @unlink($tmpFile);
            }
        }
    }

    // =========================================================
    // 内部工具方法
    // =========================================================

    /**
     * 收集通用查询参数：时间筛选（与 DataStatistics 现有口径一致）+ 关键字 + 排序 + 分页。
     */
    private function collectCommonParams(): array
    {
        return [
            'timebucket' => (string)Request::param('timebucket', ''),
            'at_time' => (string)Request::param('at_time', ''),
            'month_keys' => trim((string)Request::param('month_keys', '')),
            'keyword' => trim((string)Request::param('keyword', '')),
            'sort_field' => (string)Request::param('sort_field', ''),
            'sort_order' => (string)Request::param('sort_order', ''),
            'page' => (int)Request::param('page', 1),
            'limit' => (int)Request::param('limit', 0),
        ];
    }

    /**
     * P2：拥有供应链分析页面访问权限方可导出。
     * 动态查询 auth_rule.href = SupplyChain/index，禁止写死节点 ID。
     * 节点不存在、权限组异常时对非超管拒绝导出（不降级放行）。
     */
    private function canExportSupplierRank(): bool
    {
        $adminId = (int)session('aid');
        if ($adminId === 1) {
            return true;
        }
        if ($adminId <= 0) {
            return false;
        }

        try {
            $pageRuleId = $this->resolveSupplyChainIndexRuleId();
            if ($pageRuleId <= 0) {
                return false;
            }

            $rules = Db::table(config('database.prefix') . 'admin')->alias('a')
                ->join(config('database.prefix') . 'auth_group ag', 'a.group_id = ag.group_id', 'left')
                ->where('a.admin_id', $adminId)
                ->value('ag.rules');

            if (!is_string($rules) || trim($rules) === '') {
                return false;
            }

            $ruleList = array_values(array_filter(array_map('trim', explode(',', $rules)), function ($item) {
                return $item !== '';
            }));

            return in_array((string)$pageRuleId, $ruleList, true);
        } catch (\Throwable $e) {
            \think\facade\Log::error('[SupplyChain] canExportSupplierRank failed: ' . $e->getMessage());
            return false;
        }
    }

    /**
     * 动态解析供应链分析页面对应的 auth_rule.id（兼容大小写 href 存储差异）。
     */
    private function resolveSupplyChainIndexRuleId(): int
    {
        $hrefCandidates = [
            'SupplyChain/index',
            'supplychain/index',
        ];

        foreach ($hrefCandidates as $href) {
            $ruleId = (int)db('auth_rule')->where('href', $href)->value('id');
            if ($ruleId > 0) {
                return $ruleId;
            }
        }

        return 0;
    }

    /**
     * 根据全量产品排行列表构建 Spreadsheet（单工作表，严格 6 列：排名、产品名称、单数、销量、销售额、利润）。
     *
     * @param array $list
     * @return \PhpOffice\PhpSpreadsheet\Spreadsheet
     */
    private function buildProductRankSpreadsheet(array $list)
    {
        $spreadsheet = new \PhpOffice\PhpSpreadsheet\Spreadsheet();
        $sheet = $spreadsheet->getActiveSheet();
        $sheet->setTitle('产品排行');

        $headers = ['排名', '产品名称', '单数', '销量', '销售额', '利润'];
        foreach ($headers as $colIndex => $title) {
            $col = $colIndex + 1;
            $sheet->setCellValueByColumnAndRow($col, 1, $title);
        }

        $headerStyle = $sheet->getStyle('A1:F1');
        $headerStyle->getFont()->setBold(true);
        $headerStyle->getFill()
            ->setFillType(\PhpOffice\PhpSpreadsheet\Style\Fill::FILL_SOLID)
            ->getStartColor()->setRGB('F2F2F2');
        $headerStyle->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_CENTER)
            ->setVertical(\PhpOffice\PhpSpreadsheet\Style\Alignment::VERTICAL_CENTER);

        $rowIndex = 2;
        $rank = 1;
        foreach ($list as $item) {
            $productName = trim((string)($item['product_name'] ?? ''));
            if ($productName === '') {
                $productName = SupplyChainService::UNCLASSIFIED_PRODUCT_NAME;
            }

            $orderCount = (int)($item['order_count'] ?? 0);
            $qty = $this->toExportFloat($item['qty'] ?? 0);
            $totalPrice = $this->toExportFloat($item['total_price'] ?? 0);
            $profit = $this->toExportFloat($item['profit'] ?? 0);

            $sheet->setCellValueExplicit(
                'A' . $rowIndex,
                $rank,
                \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
            );
            // 产品名称强制文本，防止 = + - @ 被 Excel 当公式执行，同时保留前导零
            $sheet->setCellValueExplicit(
                'B' . $rowIndex,
                $productName,
                \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_STRING
            );
            $sheet->setCellValueExplicit(
                'C' . $rowIndex,
                $orderCount,
                \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
            );
            $sheet->setCellValueExplicit(
                'D' . $rowIndex,
                $qty,
                \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
            );
            $sheet->setCellValueExplicit(
                'E' . $rowIndex,
                $totalPrice,
                \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
            );
            $sheet->setCellValueExplicit(
                'F' . $rowIndex,
                $profit,
                \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
            );

            $rowIndex++;
            $rank++;
        }

        $lastDataRow = max(2, $rowIndex - 1);

        $sheet->getStyle('A2:A' . $lastDataRow)->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_RIGHT);
        $sheet->getStyle('C2:F' . $lastDataRow)->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_RIGHT);
        $sheet->getStyle('B2:B' . $lastDataRow)->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_LEFT);

        $sheet->getStyle('C2:C' . $lastDataRow)
            ->getNumberFormat()
            ->setFormatCode('#,##0');
        $sheet->getStyle('D2:D' . $lastDataRow)
            ->getNumberFormat()
            ->setFormatCode('#,##0.####');
        $sheet->getStyle('E2:F' . $lastDataRow)
            ->getNumberFormat()
            ->setFormatCode('#,##0.00');

        $sheet->freezePane('A2');
        $sheet->setAutoFilter('A1:F' . $lastDataRow);

        $sheet->getColumnDimension('A')->setWidth(8);
        $sheet->getColumnDimension('B')->setWidth(30);
        $sheet->getColumnDimension('C')->setWidth(10);
        $sheet->getColumnDimension('D')->setWidth(14);
        $sheet->getColumnDimension('E')->setWidth(16);
        $sheet->getColumnDimension('F')->setWidth(16);

        return $spreadsheet;
    }

    /**
     * 根据全量供应商排行列表构建 Spreadsheet（单工作表）。
     *
     * @param array $list
     * @return \PhpOffice\PhpSpreadsheet\Spreadsheet
     */
    private function buildSupplierRankSpreadsheet(array $list)
    {
        $spreadsheet = new \PhpOffice\PhpSpreadsheet\Spreadsheet();
        $sheet = $spreadsheet->getActiveSheet();
        $sheet->setTitle('供应商排行');

        $headers = ['排名', '供应商名称', '产品数', '销量', '销售额', '利润'];
        foreach ($headers as $colIndex => $title) {
            $col = $colIndex + 1;
            $sheet->setCellValueByColumnAndRow($col, 1, $title);
        }

        $headerStyle = $sheet->getStyle('A1:F1');
        $headerStyle->getFont()->setBold(true);
        $headerStyle->getFill()
            ->setFillType(\PhpOffice\PhpSpreadsheet\Style\Fill::FILL_SOLID)
            ->getStartColor()->setRGB('F2F2F2');
        $headerStyle->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_CENTER)
            ->setVertical(\PhpOffice\PhpSpreadsheet\Style\Alignment::VERTICAL_CENTER);

        $rowIndex = 2;
        $rank = 1;
        foreach ($list as $item) {
            $supplierName = trim((string)($item['supplier_name'] ?? ''));
            if ($supplierName === '') {
                $supplierName = '未分类供应商';
            }

            $productCount = (int)($item['product_count'] ?? 0);
            $qty = $this->toExportFloat($item['qty'] ?? 0);
            $totalPrice = $this->toExportFloat($item['total_price'] ?? 0);
            $profit = $this->toExportFloat($item['profit'] ?? 0);

            $sheet->setCellValueExplicit(
                'A' . $rowIndex,
                $rank,
                \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
            );
            // 供应商名称强制文本，防止 = + - @ 被 Excel 当公式执行
            $sheet->setCellValueExplicit(
                'B' . $rowIndex,
                $supplierName,
                \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_STRING
            );
            $sheet->setCellValueExplicit(
                'C' . $rowIndex,
                $productCount,
                \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
            );
            $sheet->setCellValueExplicit(
                'D' . $rowIndex,
                $qty,
                \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
            );
            $sheet->setCellValueExplicit(
                'E' . $rowIndex,
                $totalPrice,
                \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
            );
            $sheet->setCellValueExplicit(
                'F' . $rowIndex,
                $profit,
                \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
            );

            $rowIndex++;
            $rank++;
        }

        $lastDataRow = max(2, $rowIndex - 1);

        $sheet->getStyle('A2:A' . $lastDataRow)->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_RIGHT);
        $sheet->getStyle('C2:F' . $lastDataRow)->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_RIGHT);
        $sheet->getStyle('B2:B' . $lastDataRow)->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_LEFT);

        $sheet->getStyle('D2:D' . $lastDataRow)
            ->getNumberFormat()
            ->setFormatCode('#,##0.####');
        $sheet->getStyle('E2:F' . $lastDataRow)
            ->getNumberFormat()
            ->setFormatCode('#,##0.00');

        $sheet->freezePane('A2');
        $sheet->setAutoFilter('A1:F' . $lastDataRow);

        $sheet->getColumnDimension('A')->setWidth(8);
        $sheet->getColumnDimension('B')->setWidth(28);
        $sheet->getColumnDimension('C')->setWidth(10);
        $sheet->getColumnDimension('D')->setWidth(14);
        $sheet->getColumnDimension('E')->setWidth(16);
        $sheet->getColumnDimension('F')->setWidth(16);

        return $spreadsheet;
    }

    /**
     * 联合导出运行时完整性校验（基于本次聚合结果，不触发额外全量统计）。
     *
     * @return string 空字符串表示通过，否则为失败原因
     */
    private function validateSupplierProductDetailIntegrity(
        array $suppliers,
        int $totalSuppliers,
        int $totalDetails,
        int $emptyProductRows
    ): string {
        if (count($suppliers) !== $totalSuppliers) {
            return sprintf('total_suppliers mismatch: count=%d declared=%d', count($suppliers), $totalSuppliers);
        }

        $seen = [];
        $detailCount = 0;
        $emptyCount = 0;

        foreach ($suppliers as $supplier) {
            if (!is_array($supplier)) {
                return 'supplier item is not array';
            }
            $sid = trim((string)($supplier['supplier_id'] ?? ''));
            // 允许空 supplier_id（未分类）；重复键不允许
            if (array_key_exists($sid, $seen)) {
                return 'duplicate supplier_id grouping key';
            }
            $seen[$sid] = true;

            $products = isset($supplier['products']) && is_array($supplier['products'])
                ? $supplier['products']
                : null;
            if ($products === null) {
                return 'missing products array';
            }
            if (count($products) === 0) {
                $emptyCount++;
                continue;
            }
            foreach ($products as $product) {
                if (!is_array($product)) {
                    return 'product item is not array';
                }
                $detailCount++;
            }
        }

        if ($emptyCount !== $emptyProductRows) {
            return sprintf(
                'empty_product_supplier_rows mismatch: counted=%d declared=%d',
                $emptyCount,
                $emptyProductRows
            );
        }

        $expected = $detailCount + $emptyCount;
        if ($expected !== ($totalDetails + $emptyProductRows)) {
            return sprintf(
                'detail row count mismatch: counted=%d declared_details=%d empty=%d',
                $detailCount,
                $totalDetails,
                $emptyProductRows
            );
        }

        if ($detailCount !== $totalDetails) {
            return sprintf('total_details mismatch: counted=%d declared=%d', $detailCount, $totalDetails);
        }

        return '';
    }

    /**
     * 构建供应商及产品联合明细 Spreadsheet（单工作表 12 列，方案 A）。
     *
     * @param array $suppliers Service 返回的嵌套供应商列表（已排序，含 products）
     * @return \PhpOffice\PhpSpreadsheet\Spreadsheet
     */
    private function buildSupplierProductDetailSpreadsheet(array $suppliers)
    {
        $spreadsheet = new \PhpOffice\PhpSpreadsheet\Spreadsheet();
        $sheet = $spreadsheet->getActiveSheet();
        $sheet->setTitle('供应商及产品明细');

        $headers = [
            '供应商排名',
            '供应商名称',
            '产品数',
            '供应商销量',
            '供应商销售额',
            '供应商利润',
            '产品排名',
            '产品名称',
            '产品销量',
            '产品销售额',
            '产品采购成本',
            '产品利润',
        ];
        foreach ($headers as $colIndex => $title) {
            $sheet->setCellValueByColumnAndRow($colIndex + 1, 1, $title);
        }

        $headerLeft = $sheet->getStyle('A1:F1');
        $headerLeft->getFont()->setBold(true);
        $headerLeft->getFill()
            ->setFillType(\PhpOffice\PhpSpreadsheet\Style\Fill::FILL_SOLID)
            ->getStartColor()->setRGB('DDEBF7');
        $headerLeft->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_CENTER)
            ->setVertical(\PhpOffice\PhpSpreadsheet\Style\Alignment::VERTICAL_CENTER);

        $headerRight = $sheet->getStyle('G1:L1');
        $headerRight->getFont()->setBold(true);
        $headerRight->getFill()
            ->setFillType(\PhpOffice\PhpSpreadsheet\Style\Fill::FILL_SOLID)
            ->getStartColor()->setRGB('E2EFDA');
        $headerRight->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_CENTER)
            ->setVertical(\PhpOffice\PhpSpreadsheet\Style\Alignment::VERTICAL_CENTER);

        $commentText = '供应商汇总值按产品明细重复显示，请勿直接跨行求和。';
        foreach (['C1', 'D1', 'E1', 'F1'] as $commentCell) {
            $comment = $sheet->getComment($commentCell);
            $comment->getText()->createTextRun($commentText);
            $comment->setWidth('220pt');
            $comment->setHeight('40pt');
        }

        $rowIndex = 2;
        $supplierRank = 1;
        $writtenRows = 0;

        foreach ($suppliers as $supplier) {
            $supplierName = trim((string)($supplier['supplier_name'] ?? ''));
            if ($supplierName === '') {
                $supplierName = SupplyChainService::UNCLASSIFIED_SUPPLIER_NAME;
            }
            $productCount = (int)($supplier['product_count'] ?? 0);
            $supplierQty = $this->toExportFloat($supplier['qty'] ?? 0);
            $supplierSales = $this->toExportFloat($supplier['total_price'] ?? 0);
            $supplierProfit = $this->toExportFloat($supplier['profit'] ?? 0);

            $products = isset($supplier['products']) && is_array($supplier['products'])
                ? $supplier['products']
                : [];

            if (empty($products)) {
                // 仅当上游明确判定为合法空明细保留行时才会到达此处；不虚构产品字段
                $sheet->setCellValueExplicit(
                    'A' . $rowIndex,
                    $supplierRank,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $sheet->setCellValueExplicit(
                    'B' . $rowIndex,
                    $supplierName,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_STRING
                );
                $sheet->setCellValueExplicit(
                    'C' . $rowIndex,
                    $productCount,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $sheet->setCellValueExplicit(
                    'D' . $rowIndex,
                    $supplierQty,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $sheet->setCellValueExplicit(
                    'E' . $rowIndex,
                    $supplierSales,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $sheet->setCellValueExplicit(
                    'F' . $rowIndex,
                    $supplierProfit,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $rowIndex++;
                $writtenRows++;
                $supplierRank++;
                continue;
            }

            $productRank = 1;
            foreach ($products as $product) {
                $productName = trim((string)($product['product_name'] ?? ''));
                if ($productName === '') {
                    $productName = SupplyChainService::UNCLASSIFIED_PRODUCT_NAME;
                }
                $productQty = $this->toExportFloat($product['qty'] ?? 0);
                $productSales = $this->toExportFloat($product['total_price'] ?? 0);
                $productPurchase = $this->toExportFloat($product['purchase_price'] ?? 0);
                $productProfit = $this->toExportFloat($product['profit'] ?? 0);

                // A～F：同一供应商每条产品行完整重复写入，不合并单元格
                $sheet->setCellValueExplicit(
                    'A' . $rowIndex,
                    $supplierRank,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $sheet->setCellValueExplicit(
                    'B' . $rowIndex,
                    $supplierName,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_STRING
                );
                $sheet->setCellValueExplicit(
                    'C' . $rowIndex,
                    $productCount,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $sheet->setCellValueExplicit(
                    'D' . $rowIndex,
                    $supplierQty,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $sheet->setCellValueExplicit(
                    'E' . $rowIndex,
                    $supplierSales,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $sheet->setCellValueExplicit(
                    'F' . $rowIndex,
                    $supplierProfit,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $sheet->setCellValueExplicit(
                    'G' . $rowIndex,
                    $productRank,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $sheet->setCellValueExplicit(
                    'H' . $rowIndex,
                    $productName,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_STRING
                );
                $sheet->setCellValueExplicit(
                    'I' . $rowIndex,
                    $productQty,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $sheet->setCellValueExplicit(
                    'J' . $rowIndex,
                    $productSales,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $sheet->setCellValueExplicit(
                    'K' . $rowIndex,
                    $productPurchase,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );
                $sheet->setCellValueExplicit(
                    'L' . $rowIndex,
                    $productProfit,
                    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_NUMERIC
                );

                $rowIndex++;
                $writtenRows++;
                $productRank++;
            }
            $supplierRank++;
        }

        if ($writtenRows <= 0) {
            $spreadsheet->disconnectWorksheets();
            unset($spreadsheet);
            throw new \RuntimeException('联合导出展开后无数据行');
        }

        $lastDataRow = max(2, $rowIndex - 1);

        $sheet->getStyle('A2:A' . $lastDataRow)->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_RIGHT);
        $sheet->getStyle('C2:G' . $lastDataRow)->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_RIGHT);
        $sheet->getStyle('I2:L' . $lastDataRow)->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_RIGHT);
        $sheet->getStyle('B2:B' . $lastDataRow)->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_LEFT);
        $sheet->getStyle('H2:H' . $lastDataRow)->getAlignment()
            ->setHorizontal(\PhpOffice\PhpSpreadsheet\Style\Alignment::HORIZONTAL_LEFT);

        $sheet->getStyle('D2:D' . $lastDataRow)
            ->getNumberFormat()
            ->setFormatCode('#,##0.####');
        $sheet->getStyle('I2:I' . $lastDataRow)
            ->getNumberFormat()
            ->setFormatCode('#,##0.####');
        $sheet->getStyle('E2:F' . $lastDataRow)
            ->getNumberFormat()
            ->setFormatCode('#,##0.00');
        $sheet->getStyle('J2:L' . $lastDataRow)
            ->getNumberFormat()
            ->setFormatCode('#,##0.00');

        $sheet->freezePane('C2');
        $sheet->setAutoFilter('A1:L' . $lastDataRow);

        $sheet->getColumnDimension('A')->setWidth(12);
        $sheet->getColumnDimension('B')->setWidth(40);
        $sheet->getColumnDimension('C')->setWidth(10);
        $sheet->getColumnDimension('D')->setWidth(16);
        $sheet->getColumnDimension('E')->setWidth(20);
        $sheet->getColumnDimension('F')->setWidth(20);
        $sheet->getColumnDimension('G')->setWidth(12);
        $sheet->getColumnDimension('H')->setWidth(30);
        $sheet->getColumnDimension('I')->setWidth(14);
        $sheet->getColumnDimension('J')->setWidth(18);
        $sheet->getColumnDimension('K')->setWidth(18);
        $sheet->getColumnDimension('L')->setWidth(18);

        return $spreadsheet;
    }

    /**
     * 将统计值转为可写入 Excel 的 float，保留原始精度；非法值按 0。
     *
     * @param mixed $value
     * @return float
     */
    private function toExportFloat($value): float
    {
        if (is_int($value) || is_float($value)) {
            return (float)$value;
        }
        if ($value === null || $value === '') {
            return 0.0;
        }
        if (is_string($value)) {
            $normalized = str_replace(',', '', trim($value));
            if ($normalized === '' || !is_numeric($normalized)) {
                return 0.0;
            }
            return (float)$normalized;
        }
        if (is_numeric($value)) {
            return (float)$value;
        }
        return 0.0;
    }

    /**
     * 在系统临时目录创建安全、唯一的临时文件路径（非 web 可访问目录）。
     */
    private function createSecureTempFilePath(string $prefix): string
    {
        $tmpDir = sys_get_temp_dir();
        if (!is_string($tmpDir) || $tmpDir === '' || !is_dir($tmpDir) || !is_writable($tmpDir)) {
            return '';
        }

        $tmpFile = tempnam($tmpDir, $prefix);
        if ($tmpFile === false || !is_string($tmpFile) || $tmpFile === '') {
            return '';
        }

        return $tmpFile;
    }

    /**
     * 确认临时 XLSX 可读后，输出下载响应（产品排行 / 供应商排行共用）。
     * 成功路径：关闭句柄 → 删除本次临时文件 → exit（避免 ThinkPHP 后续输出污染）。
     * 注意：PHP 对嵌套调用中的 exit 不一定保证外层 finally 执行，故成功路径必须在 exit 前主动 unlink。
     * shutdown 清理已前置到临时文件创建成功后注册，此处不再重复注册。
     */
    private function outputRankXlsxFile(string $tmpFile, string $cnPrefix, string $asciiPrefix): void
    {
        if ($tmpFile !== '') {
            clearstatcache(true, $tmpFile);
        }
        if ($tmpFile === '' || !is_file($tmpFile) || !is_readable($tmpFile)) {
            throw new \RuntimeException('导出临时文件不存在或不可读');
        }

        $fileSize = (int)@filesize($tmpFile);
        if ($fileSize <= 0) {
            throw new \RuntimeException('导出临时文件为空');
        }

        // 必须先成功打开文件句柄，再发送下载响应头，避免 fopen 失败时已变成 Excel 下载响应
        $fp = @fopen($tmpFile, 'rb');
        if ($fp === false) {
            throw new \RuntimeException('无法读取导出临时文件');
        }

        $streamStarted = false;
        try {
            if (!$this->clearOutputBuffersSafely()) {
                throw new \RuntimeException('无法清理输出缓冲，已终止导出以免损坏文件');
            }

            if (headers_sent($headerFile, $headerLine)) {
                throw new \RuntimeException(
                    '响应头已发送，无法开始文件下载'
                    . ($headerFile ? (" @ {$headerFile}:{$headerLine}") : '')
                );
            }

            $timestamp = date('Ymd_His');
            $fileName = $cnPrefix . '_' . $timestamp . '.xlsx';
            $asciiFileName = $asciiPrefix . '_' . $timestamp . '.xlsx';
            $encodedFileName = rawurlencode($fileName);

            header('Content-Type: application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
            header("Content-Disposition: attachment; filename=\"{$asciiFileName}\"; filename*=UTF-8''{$encodedFileName}");
            // 敏感经营数据：禁止中间缓存与共享缓存
            header('Cache-Control: private, no-store, no-cache, must-revalidate, max-age=0');
            header('Pragma: no-cache');
            header('Expires: 0');
            header('Content-Length: ' . (string)$fileSize);

            $streamStarted = true;
            $bytesSent = fpassthru($fp);
            if ($bytesSent === false || (int)$bytesSent !== $fileSize) {
                \think\facade\Log::error(sprintf(
                    '[SupplyChain] outputRankXlsxFile incomplete stream: prefix=%s sent=%s expected=%d',
                    $asciiPrefix,
                    $bytesSent === false ? 'false' : (string)$bytesSent,
                    $fileSize
                ));
            }
        } finally {
            if (is_resource($fp)) {
                fclose($fp);
            }
            // 成功输出路径：在 exit 之前明确删除本次临时文件
            if (is_string($tmpFile) && $tmpFile !== '' && is_file($tmpFile)) {
                if (!@unlink($tmpFile) && is_file($tmpFile)) {
                    \think\facade\Log::warning('[SupplyChain] outputRankXlsxFile unlink failed: ' . $tmpFile);
                }
            }
        }

        // 已开始输出文件流后不得再返回框架响应；exit 终止后续输出
        if ($streamStarted) {
            exit;
        }
    }

    /**
     * 安全清理输出缓冲：限制轮次，遇不可移除缓冲时立即失败，避免死循环。
     */
    private function clearOutputBuffersSafely(): bool
    {
        $maxRounds = 32;
        $rounds = 0;
        while (ob_get_level() > 0 && $rounds < $maxRounds) {
            $levelBefore = ob_get_level();
            $cleaned = @ob_end_clean();
            $rounds++;
            if ($cleaned === false && ob_get_level() >= $levelBefore) {
                return false;
            }
        }
        return ob_get_level() === 0;
    }

    /**
     * 为本次导出临时文件注册 shutdown 清理（仅删除传入路径，不触碰其它临时文件）。
     */
    private function registerSupplierRankTempFileCleanup(string $tmpFile): void
    {
        if ($tmpFile === '') {
            return;
        }
        register_shutdown_function(static function () use ($tmpFile) {
            if (is_string($tmpFile) && $tmpFile !== '' && is_file($tmpFile)) {
                @unlink($tmpFile);
            }
        });
    }
}
