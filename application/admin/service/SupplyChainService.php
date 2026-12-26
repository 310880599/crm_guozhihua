<?php

namespace app\admin\service;

use think\Db;

/**
 * 供应链分析服务（V1）。
 *
 * 数据来源：
 *   crm_order_item（明细）INNER JOIN crm_client_order（订单头，别名 o）ON oi.order_id = o.id
 *
 * 统计口径（强制约定，禁止修改 application/admin/controller/DataStatistics.php，本服务独立实现，
 * 但时间筛选参数名与优先级、订单状态口径均与 DataStatistics 现有逻辑保持一致）：
 *   1) 订单状态：o.check_status = 2（审核通过）
 *   2) 时间字段：o.order_time
 *   3) 时间参数优先级：month_keys > at_time > timebucket，均为空时默认取当月（month）
 *      - month_keys：逗号分隔的 "YYYY-MM" 列表，可多选
 *      - at_time：自定义区间，支持 "YYYY-MM-DD,YYYY-MM-DD" 或 "YYYY-MM-DD - YYYY-MM-DD"
 *      - timebucket：today/yesterday/week/month/year/last_month
 *
 * 分组规则：
 *   - 产品维度：按 trim(oi.product_name) 的订单快照名称分组（normalizeProductName），
 *     仅 trim 后完全相同才合并；不做 LIKE/包含/模糊/相似度合并。
 *     历史改名按订单快照分别统计（方案 A），不 JOIN crm_products 用主档名覆盖。
 *   - 供应商维度：仍按 oi.supplier_id 分组，supplier_name 仅作为展示字段。
 *   - 产品未分类：normalizeProductName(product_name) === '' →「未分类产品」；
 *     供应商未分类：supplier_id 为空 →「未分类供应商」。
 *   - 未分类分组仅用于统计展示（参与销量/金额/成本/利润汇总），不允许作为详情下钻对象，
 *     详情下钻的参数校验见 Controller。
 *
 * 展示名称口径：
 *   - 产品：分组键即为规范化后的快照名称，直接作为展示名（空名用「未分类产品」占位）。
 *   - 供应商：同一 supplier_id 在筛选范围内可能有多笔订单、多个快照名称，
 *     展示名称取“当前筛选范围内最近一笔审核通过订单”的快照名称：
 *     fetchRows() 按 o.order_time desc, o.id desc 排序，aggregateRows() 按该顺序遍历，
 *     一个分组第一次遇到的非空名称即为最近订单名称（最近为空则向后取非空；整组空则用占位名）。
 *
 * 利润口径（正式）：
 *   唯一权威来源：crm_client_order.profit（订单最终利润，已含运费/税费/调试费/佣金扣除）。
 *   供应链分析不得自行再算 shipping_cost / tax_amount / debugging_cost / sales_commission，
 *   也不得以 SUM(oi.sub_profit) 作为正式利润统计。
 *   流程：fetchRows() 取当前展示/统计目标明细 → allocateProfitToRows() 按「整张订单全部明细」
 *   将 order.profit 固定分摊到每条明细（写入 allocated_profit）→ aggregateRows() /
 *   aggregateRowsByProductName() / resolveLineProfit() 只读 allocated_profit → buildSummaryTotals()。
 *   分摊优先级：1) SUM(total_price)>0 按 total_price；2) 否则 SUM(qty)>0 按 qty；
 *   3) 否则按明细条数平均。单明细订单直接继承整单利润。多明细时前 N-1 条四舍五入到分，
 *   最后一条（按 item_id ASC）吸收尾差，保证 SUM(allocated_profit)=order.profit。
 *   支持负利润；keyword / product_name / supplier_id 筛选只决定哪些明细进入结果集，
 *   不改变整单固定分摊结果（分母始终是整张订单完整明细，而非当前筛选子集）。
 *
 * keyword 搜索口径：
 *   - 产品模式：直接对 oi.product_name LIKE keyword 过滤明细，再按 normalizeProductName 聚合。
 *     LIKE 只是搜索，不是合并规则（如搜「水带」可同时命中「水带」「消防水带」两行）。
 *   - 供应商模式：仍用两阶段查询（findMatchedSupplierIds → supplier_id IN (...)），
 *     keyword 只决定哪些供应商 ID 被选中，再取这些 ID 的全部历史明细参与统计。
 *   若供应商 keyword 未匹配到任何 ID，直接返回空结果，不做兜底全量查询。
 *   「未分类产品/未分类供应商」不参与名称匹配下钻，规则不变。
 */
class SupplyChainService
{
    /** 规范化产品名为空时的展示名称 */
    const UNCLASSIFIED_PRODUCT_NAME = '未分类产品';

    /** supplier_id 为空时的展示名称 */
    const UNCLASSIFIED_SUPPLIER_NAME = '未分类供应商';

    /** 允许的排序字段白名单，防止排序字段被外部任意传入。order_count 仅产品聚合行具备该字段。 */
    const SORT_FIELD_WHITELIST = ['qty', 'total_price', 'purchase_price', 'profit', 'product_count', 'order_count'];

    /** 排序字段缺省/降级时使用的默认字段 */
    const DEFAULT_SORT_FIELD = 'qty';

    /**
     * 产品排行：按规范化 product_name（trim 后完全相同）分组统计单数、销量、销售额、进价、利润。
     *
     * summary 基于筛选条件下的完整聚合结果计算（分页前），而非当前页数据：
     *   product_count：有效（非空）产品名称数量，"未分类产品"不计入
     *   qty/total_price/purchase_price/profit：全部分组（含"未分类产品"）之和
     *   不输出单数合计：各产品 order_count 相加不等于公司去重订单数。
     *
     * @param array $params timebucket/at_time/month_keys/keyword/sort_field/sort_order/page/limit
     * @return array{list: array<int, array>, total: int, summary: array}
     */
    public function getProductRank(array $params = []): array
    {
        $extraWhere = [];
        $keyword = trim((string)($params['keyword'] ?? ''));
        if ($keyword !== '') {
            // 产品模式：直接 LIKE 快照名称，再按规范化名称聚合（LIKE 是搜索不是合并）
            $extraWhere[] = ['oi.product_name', 'like', '%' . $keyword . '%'];
        }

        $rows = $this->fetchAllocatedRows($params, $extraWhere);
        if ($keyword !== '' && empty($rows)) {
            return $this->buildEmptyProductRankResult();
        }

        $list = $this->aggregateRowsByProductName($rows);

        $totals = $this->buildSummaryTotals($list);
        $summary = [
            'product_count' => $this->countValidProductNameGroups($list),
            'qty' => $totals['qty'],
            'total_price' => $totals['total_price'],
            'purchase_price' => $totals['purchase_price'],
            'profit' => $totals['profit'],
        ];

        $result = $this->sortAndPaginate($list, $params);
        $result['summary'] = $summary;
        return $result;
    }

    /**
     * 供应商排行：按 supplier_id 分组统计销量、销售额、进价、利润，并附带该供应商成交过的
     * 不同产品名称数量（product_count，按 normalizeProductName 去重，空名称不计入）。
     *
     * summary 基于筛选条件下的完整聚合结果计算（分页前），而非当前页数据：
     *   supplier_count：有效（非空）supplier_id 的不同供应商数量，"未分类供应商"不计入
     *   product_count：当前筛选范围内全部行（不分供应商）里有效产品名称的去重总数
     *   qty/total_price/purchase_price/profit：全部分组（含"未分类供应商"）之和
     *
     * @param array $params timebucket/at_time/month_keys/keyword/sort_field/sort_order/page/limit
     * @return array{list: array<int, array>, total: int, summary: array}
     */
    public function getSupplierRank(array $params = []): array
    {
        $extraWhere = [];
        $keyword = trim((string)($params['keyword'] ?? ''));
        if ($keyword !== '') {
            $matchedIds = $this->findMatchedSupplierIds($params, $keyword);
            if (empty($matchedIds)) {
                return $this->buildEmptySupplierRankResult();
            }
            $extraWhere[] = ['oi.supplier_id', 'in', $matchedIds];
        }

        $rows = $this->fetchAllocatedRows($params, $extraWhere);
        $list = $this->aggregateRows(
            $rows,
            'supplier_id',
            'supplier_name',
            self::UNCLASSIFIED_SUPPLIER_NAME,
            'product_name',
            'product_count'
        );

        $totals = $this->buildSummaryTotals($list);
        $summary = [
            'supplier_count' => $this->countValidGroups($list, 'supplier_id'),
            'product_count' => $this->countDistinctProductNames($rows),
            'qty' => $totals['qty'],
            'total_price' => $totals['total_price'],
            'purchase_price' => $totals['purchase_price'],
            'profit' => $totals['profit'],
        ];

        $result = $this->sortAndPaginate($list, $params);
        $result['summary'] = $summary;
        return $result;
    }

    /**
     * 指定产品的供应商拆分：给定规范化产品名称，按 supplier_id 分组统计该产品各供应商数据。
     *
     * 查询条件：TRIM(oi.product_name) = 规范化名称，以覆盖同名不同 product_id 的全部明细。
     * 注意：未分类产品（名称为空）仅用于统计展示，不允许作为详情下钻对象，
     * 空名称的校验由 Controller 拦截，本方法不做二次处理。
     *
     * @param string $productName 产品名称（对应订单快照 oi.product_name，调用方应已 trim）
     * @param array $params timebucket/at_time/month_keys/sort_field/sort_order/page/limit
     * @return array{list: array<int, array>, total: int, summary: array}
     */
    public function getSupplierBreakdownByProductName(string $productName, array $params = []): array
    {
        $normalizedName = $this->normalizeProductName($productName);
        $rows = $this->fetchAllocatedRows($params, [
            [
                'raw' => 'TRIM(oi.product_name) = :sc_product_name',
                'bind' => ['sc_product_name' => $normalizedName],
            ],
        ]);
        $list = $this->aggregateRows($rows, 'supplier_id', 'supplier_name', self::UNCLASSIFIED_SUPPLIER_NAME);

        $totals = $this->buildSummaryTotals($list);
        $summary = [
            'supplier_count' => $this->countValidGroups($list, 'supplier_id'),
            'qty' => $totals['qty'],
            'total_price' => $totals['total_price'],
            'purchase_price' => $totals['purchase_price'],
            'profit' => $totals['profit'],
        ];

        $result = $this->sortAndPaginate($list, $params);
        $result['summary'] = $summary;
        return $result;
    }

    /**
     * 兼容旧方法名：语义已改为按产品名称下钻，内部转发到 getSupplierBreakdownByProductName()。
     *
     * @param string $productName 产品名称（原参数名 $productId，语义已变更）
     * @param array $params
     * @return array{list: array<int, array>, total: int, summary: array}
     */
    public function getSupplierBreakdownByProduct(string $productName, array $params = []): array
    {
        return $this->getSupplierBreakdownByProductName($productName, $params);
    }

    /**
     * 指定供应商的产品拆分：给定 supplier_id，按规范化 product_name 分组统计该供应商各产品数据。
     *
     * 注意：未分类分组（supplier_id 为空）仅用于统计展示，不允许作为详情下钻对象，
     * 空 supplier_id 的校验由 Controller 拦截，本方法不做二次处理。
     *
     * @param string $supplierId 供应商ID（对应 crm_order_item.supplier_id）
     * @param array $params timebucket/at_time/month_keys/sort_field/sort_order/page/limit
     * @return array{list: array<int, array>, total: int, summary: array}
     */
    public function getProductBreakdownBySupplier(string $supplierId, array $params = []): array
    {
        $rows = $this->fetchAllocatedRows($params, [['oi.supplier_id', '=', trim($supplierId)]]);
        $list = $this->aggregateRowsByProductName($rows);

        $totals = $this->buildSummaryTotals($list);
        $summary = [
            'product_count' => $this->countValidProductNameGroups($list),
            'qty' => $totals['qty'],
            'total_price' => $totals['total_price'],
            'purchase_price' => $totals['purchase_price'],
            'profit' => $totals['profit'],
        ];

        $result = $this->sortAndPaginate($list, $params);
        $result['summary'] = $summary;
        return $result;
    }

    /**
     * 全部供应商及对应产品明细联合统计（供联合 Excel 导出）。
     *
     * 方案二：与 getSupplierRank 相同的 keyword/时间处理 → 仅调用一次 fetchAllocatedRows
     * → aggregateRows 得到供应商汇总 → 按 supplier_id 分桶 → 每桶 aggregateRowsByProductName
     * → 顶部 sort_field/order 排序供应商，中间 mid_sort_field/order 排序各供应商内部产品。
     *
     * 不循环调用 getProductBreakdownBySupplier；不改变正式利润分摊算法。
     *
     * @param array $params timebucket/at_time/month_keys/keyword/sort_field/sort_order
     *                      /mid_sort_field/mid_sort_order（page/limit 由调用方强制为 1/0）
     * @return array{
     *   suppliers: array<int, array>,
     *   total_suppliers: int,
     *   total_details: int,
     *   allocated_rows: int,
     *   empty_product_supplier_rows: int
     * }
     */
    public function getSupplierProductDetailRank(array $params = []): array
    {
        $extraWhere = [];
        $keyword = trim((string)($params['keyword'] ?? ''));
        if ($keyword !== '') {
            $matchedIds = $this->findMatchedSupplierIds($params, $keyword);
            if (empty($matchedIds)) {
                return $this->buildEmptySupplierProductDetailResult();
            }
            $extraWhere[] = ['oi.supplier_id', 'in', $matchedIds];
        }

        // 正式导出链路：基础已分摊明细原则上仅取一次（内部仍可能按订单批次加载整单明细）
        $rows = $this->fetchAllocatedRows($params, $extraWhere);
        $allocatedRows = count($rows);

        $supplierList = $this->aggregateRows(
            $rows,
            'supplier_id',
            'supplier_name',
            self::UNCLASSIFIED_SUPPLIER_NAME,
            'product_name',
            'product_count'
        );

        // 与 aggregateRows 相同的 trim 规范化键分桶，保证未分类（空 ID）及同名不同 ID 不串组
        $buckets = [];
        foreach ($rows as $row) {
            $sid = trim((string)($row['supplier_id'] ?? ''));
            if (!isset($buckets[$sid])) {
                $buckets[$sid] = [];
            }
            $buckets[$sid][] = $row;
        }
        // 释放行级大数组引用，避免与分桶长期并存
        unset($rows);

        $midSortField = $this->normalizeMidSortFieldForExport($params['mid_sort_field'] ?? '');
        $midSortOrder = $this->normalizeMidSortOrderForExport($params['mid_sort_order'] ?? '');

        $supplierSortParams = [
            'sort_field' => $params['sort_field'] ?? self::DEFAULT_SORT_FIELD,
            'sort_order' => $params['sort_order'] ?? 'desc',
            'page' => 1,
            'limit' => 0,
        ];
        $sortedSuppliers = $this->sortAndPaginate($supplierList, $supplierSortParams);
        $supplierList = $sortedSuppliers['list'];
        unset($sortedSuppliers, $supplierSortParams);

        $midSortParams = [
            'sort_field' => $midSortField,
            'sort_order' => $midSortOrder,
            'page' => 1,
            'limit' => 0,
        ];

        $resultSuppliers = [];
        $seenSupplierKeys = [];
        $totalDetails = 0;
        $emptyProductSupplierRows = 0;

        foreach ($supplierList as $supplier) {
            $sid = trim((string)($supplier['supplier_id'] ?? ''));
            if (isset($seenSupplierKeys[$sid])) {
                throw new \RuntimeException('供应商分组键重复，联合统计中止');
            }
            $seenSupplierKeys[$sid] = true;

            if (!array_key_exists($sid, $buckets)) {
                // 同一批基础明细聚合出的供应商必须能分到桶；键不一致视为程序错误
                throw new \RuntimeException('供应商分桶键与汇总键不一致，联合统计中止');
            }

            $bucketRows = $buckets[$sid];
            unset($buckets[$sid]);

            $products = $this->aggregateRowsByProductName($bucketRows);
            unset($bucketRows);

            if (empty($products)) {
                // 理论上同一批明细不应出现「有供应商汇总、无产品」；视为程序错误，拒绝导出
                throw new \RuntimeException('供应商存在汇总但产品列表为空，联合统计中止');
            }

            $sortedProducts = $this->sortAndPaginate($products, $midSortParams);
            $products = $sortedProducts['list'];
            unset($sortedProducts);

            if (empty($products)) {
                throw new \RuntimeException('产品排序后分组丢失，联合统计中止');
            }

            $productRowCount = count($products);
            $totalDetails += $productRowCount;

            $resultSuppliers[] = [
                'supplier_id' => $sid,
                'supplier_name' => (string)($supplier['supplier_name'] ?? self::UNCLASSIFIED_SUPPLIER_NAME),
                'product_count' => (int)($supplier['product_count'] ?? 0),
                'qty' => $supplier['qty'] ?? 0,
                'total_price' => $supplier['total_price'] ?? 0,
                'purchase_price' => $supplier['purchase_price'] ?? 0,
                'profit' => $supplier['profit'] ?? 0,
                'products' => $products,
            ];
        }

        // 排序后供应商不得丢失；若仍有未消费分桶，说明汇总与分桶不一致
        if (!empty($buckets)) {
            throw new \RuntimeException('存在未关联到供应商汇总的产品分桶，联合统计中止');
        }
        unset($buckets, $supplierList, $seenSupplierKeys, $midSortParams);

        $totalSuppliers = count($resultSuppliers);
        if ($totalDetails !== $this->countNestedProductRows($resultSuppliers)) {
            throw new \RuntimeException('明细行数统计不一致，联合统计中止');
        }

        return [
            'suppliers' => $resultSuppliers,
            'total_suppliers' => $totalSuppliers,
            'total_details' => $totalDetails,
            'allocated_rows' => $allocatedRows,
            'empty_product_supplier_rows' => $emptyProductSupplierRows,
        ];
    }

    /**
     * 联合导出无匹配关键字时的空结果结构。
     */
    private function buildEmptySupplierProductDetailResult(): array
    {
        return [
            'suppliers' => [],
            'total_suppliers' => 0,
            'total_details' => 0,
            'allocated_rows' => 0,
            'empty_product_supplier_rows' => 0,
        ];
    }

    /**
     * 中间产品排序字段白名单（不含 product_count）；非法值恢复为 profit。
     */
    private function normalizeMidSortFieldForExport($field): string
    {
        $whitelist = ['profit', 'qty', 'total_price', 'purchase_price'];
        $field = (string)$field;
        return in_array($field, $whitelist, true) ? $field : 'profit';
    }

    /**
     * 中间产品排序方向；非法值恢复为 desc。
     */
    private function normalizeMidSortOrderForExport($order): string
    {
        return strtolower((string)$order) === 'asc' ? 'asc' : 'desc';
    }

    /**
     * 统计嵌套结构中全部产品明细行数。
     */
    private function countNestedProductRows(array $suppliers): int
    {
        $count = 0;
        foreach ($suppliers as $supplier) {
            $products = isset($supplier['products']) && is_array($supplier['products'])
                ? $supplier['products']
                : [];
            $count += count($products);
        }
        return $count;
    }

    // =========================================================
    // 内部实现
    // =========================================================

    /**
     * 拉取明细行级数据并完成订单利润分摊（四个公开入口统一走此方法，避免漏接分摊）。
     *
     * @param array $params timebucket/at_time/month_keys
     * @param array<int, array{0:string,1:string,2:mixed}> $extraWhere 追加的 [field, op, value] 条件
     */
    private function fetchAllocatedRows(array $params, array $extraWhere = []): array
    {
        return $this->allocateProfitToRows($this->fetchRows($params, $extraWhere));
    }

    /**
     * 拉取明细行级数据（不在 SQL 层分组，聚合统一在 PHP 层完成）。
     *
     * 注意：keyword / product_name / supplier_id 等 extraWhere 可能导致某一订单只返回部分明细。
     * 正式利润不得在此处或仅基于本结果集计算分摊分母；须先经 allocateProfitToRows()
     * 按整张订单完整明细固定分摊后再聚合。
     *
     * 固定按 o.order_time desc, o.id desc 排序：保证同一分组内行的遍历顺序稳定，
     * 且第一行即为当前筛选范围内最近一笔审核通过订单，供 aggregateRows() 取展示名称使用。
     *
     * @param array $params timebucket/at_time/month_keys
     * @param array<int, array> $extraWhere 追加条件：
     *   - 普通：[field, op, value]
     *   - 原生：['raw' => 'SQL', 'bind' => [...]]（用于 TRIM(oi.product_name)=? 等）
     */
    private function fetchRows(array $params, array $extraWhere = []): array
    {
        $query = Db::table('crm_order_item')->alias('oi')
            ->join('crm_client_order o', 'oi.order_id = o.id', 'INNER');

        $query->where('o.check_status', '=', 2)
            ->where('o.is_deleted', '=', 0);
        $this->applyTimeFilter(
            $query,
            (string)($params['timebucket'] ?? ''),
            (string)($params['at_time'] ?? ''),
            (string)($params['month_keys'] ?? '')
        );

        foreach ($extraWhere as $condition) {
            if (is_array($condition) && isset($condition['raw'])) {
                $query->whereRaw((string)$condition['raw'], (array)($condition['bind'] ?? []));
                continue;
            }
            $query->where($condition[0], $condition[1], $condition[2]);
        }

        $rows = $query
            ->field(
                'oi.id as item_id, oi.order_id, o.id as o_id, o.order_time as order_time, o.profit as order_profit, ' .
                'oi.product_id, oi.product_name, oi.supplier_id, oi.supplier_name, ' .
                'IFNULL(oi.qty,0) as qty, IFNULL(oi.total_price,0) as total_price, ' .
                'IFNULL(oi.purchase_price,0) as purchase_price, IFNULL(oi.sub_profit,0) as sub_profit'
            )
            ->order('o.order_time desc,o.id desc')
            ->select();

        return (array)$rows;
    }

    /**
     * 将 crm_client_order.profit 按整张订单完整明细固定分摊到当前结果行。
     *
     * 关键筛选结果可能只含某订单的部分明细（keyword / 下钻），分母必须来自这些订单的
     * 全部明细（不再带 product_name / supplier_id / keyword 限制）。尾差在整单分摊阶段处理完毕，
     * 不对当前筛选子集重做尾差，从而保证同一明细在任意页面上的 allocated_profit 一致。
     *
     * @param array $rows fetchRows() 返回的目标行
     * @return array 已写入 allocated_profit 的行
     */
    private function allocateProfitToRows(array $rows): array
    {
        if (empty($rows)) {
            return $rows;
        }

        $orderProfitMap = [];
        $orderIds = [];
        foreach ($rows as $row) {
            $orderId = (int)($row['order_id'] ?? $row['o_id'] ?? 0);
            if ($orderId <= 0) {
                continue;
            }
            if (!isset($orderProfitMap[$orderId])) {
                $orderProfitMap[$orderId] = (float)($row['order_profit'] ?? 0);
                $orderIds[] = $orderId;
            }
        }

        if (empty($orderIds)) {
            foreach ($rows as &$row) {
                $row['allocated_profit'] = 0.0;
            }
            unset($row);
            return $rows;
        }

        $fullItemsByOrder = $this->loadFullOrderItemsForAllocation($orderIds);
        $allocatedByItemId = $this->buildItemAllocatedProfitMap($fullItemsByOrder, $orderProfitMap);

        foreach ($rows as &$row) {
            $itemId = (int)($row['item_id'] ?? 0);
            if ($itemId > 0 && array_key_exists($itemId, $allocatedByItemId)) {
                $row['allocated_profit'] = $allocatedByItemId[$itemId];
            } else {
                $row['allocated_profit'] = 0.0;
            }
        }
        unset($row);

        return $rows;
    }

    /**
     * 按 order_id IN (...) 批量加载订单完整明细（仅 id/order_id/total_price/qty），
     * 不附加产品/供应商/keyword 过滤。order_id 较多时分批查询，避免 N+1。
     *
     * @param array<int, int> $orderIds
     * @return array<int, array<int, array{item_id:int, order_id:int, total_price:float, qty:float}>>
     */
    private function loadFullOrderItemsForAllocation(array $orderIds): array
    {
        $orderIds = array_values(array_unique(array_map('intval', $orderIds)));
        $fullItemsByOrder = [];
        if (empty($orderIds)) {
            return $fullItemsByOrder;
        }

        $batchSize = 500;
        foreach (array_chunk($orderIds, $batchSize) as $chunk) {
            $items = (array)Db::table('crm_order_item')
                ->where('order_id', 'in', $chunk)
                ->field('id as item_id, order_id, IFNULL(total_price,0) as total_price, IFNULL(qty,0) as qty')
                ->order('id asc')
                ->select();

            foreach ($items as $item) {
                $orderId = (int)($item['order_id'] ?? 0);
                if ($orderId <= 0) {
                    continue;
                }
                if (!isset($fullItemsByOrder[$orderId])) {
                    $fullItemsByOrder[$orderId] = [];
                }
                $fullItemsByOrder[$orderId][] = [
                    'item_id' => (int)($item['item_id'] ?? 0),
                    'order_id' => $orderId,
                    'total_price' => (float)($item['total_price'] ?? 0),
                    'qty' => (float)($item['qty'] ?? 0),
                ];
            }
        }

        return $fullItemsByOrder;
    }

    /**
     * 基于整张订单完整明细计算每条 item_id 的固定 allocated_profit。
     *
     * @param array<int, array<int, array{item_id:int, order_id:int, total_price:float, qty:float}>> $fullItemsByOrder
     * @param array<int, float> $orderProfitMap order_id => order.profit
     * @return array<int, float> item_id => allocated_profit
     */
    private function buildItemAllocatedProfitMap(array $fullItemsByOrder, array $orderProfitMap): array
    {
        $allocatedByItemId = [];
        foreach ($orderProfitMap as $orderId => $orderProfit) {
            $items = $fullItemsByOrder[$orderId] ?? [];
            if (empty($items)) {
                continue;
            }

            // 稳定顺序：item_id ASC，保证尾差落点与筛选无关
            usort($items, function ($a, $b) {
                return ((int)$a['item_id']) <=> ((int)$b['item_id']);
            });

            foreach ($this->allocateOrderProfitToItems((float)$orderProfit, $items) as $itemId => $profit) {
                $allocatedByItemId[(int)$itemId] = $profit;
            }
        }

        return $allocatedByItemId;
    }

    /**
     * 单个订单内将 order_profit 分摊到完整明细列表。
     *
     * 规则与 OrderProductProfitAllocationService 基础算法对齐：
     *   1) 单明细：直接继承整单利润；
     *   2) 多明细：SUM(total_price)>0 按金额；否则 SUM(qty)>0 按数量；否则按条数平均；
     *   3) 前 N-1 条 round(., 2)，最后一条 = round(order_profit - 前 N-1 合计, 2)；
     *   4) 支持负利润，不做 max(0)/abs。
     *
     * @param float $orderProfit
     * @param array<int, array{item_id:int, total_price:float, qty:float}> $items 已按 item_id ASC
     * @return array<int, float> item_id => allocated_profit
     */
    private function allocateOrderProfitToItems(float $orderProfit, array $items): array
    {
        $normalized = [];
        foreach ($items as $item) {
            $itemId = (int)($item['item_id'] ?? 0);
            if ($itemId <= 0) {
                continue;
            }
            $normalized[] = [
                'item_id' => $itemId,
                'total_price' => (float)($item['total_price'] ?? 0),
                'qty' => (float)($item['qty'] ?? 0),
            ];
        }

        $itemCount = count($normalized);
        if ($itemCount === 0) {
            return [];
        }

        if ($itemCount === 1) {
            return [$normalized[0]['item_id'] => round($orderProfit, 2)];
        }

        $priceDenominator = 0.0;
        $qtyDenominator = 0.0;
        foreach ($normalized as $item) {
            $priceDenominator += $item['total_price'];
            $qtyDenominator += $item['qty'];
        }

        $result = [];
        $runningRounded = 0.0;
        foreach ($normalized as $idx => $item) {
            if ($idx < $itemCount - 1) {
                if ($priceDenominator > 0.0) {
                    $allocated = round($orderProfit * $item['total_price'] / $priceDenominator, 2);
                } elseif ($qtyDenominator > 0.0) {
                    $allocated = round($orderProfit * $item['qty'] / $qtyDenominator, 2);
                } else {
                    $allocated = round($orderProfit / $itemCount, 2);
                }
                $runningRounded += $allocated;
            } else {
                $allocated = round($orderProfit - $runningRounded, 2);
            }
            $result[$item['item_id']] = $allocated;
        }

        return $result;
    }

    /**
     * keyword 两阶段查询 - 第一阶段：按 supplier_name LIKE keyword 找出匹配的 supplier_id 列表。
     *
     * 统计基础口径与 fetchRows() 完全一致（crm_order_item INNER JOIN crm_client_order，
     * check_status=2，且调用同一个 applyTimeFilter()），仅额外附加 supplier_name LIKE 条件。
     * 只返回去重、非空的 supplier_id；产品模式 keyword 已改为直接 LIKE，不再使用同类产品 ID 预查。
     *
     * @param array $params timebucket/at_time/month_keys
     * @param string $keyword 已 trim 过的非空关键字
     * @return array<int, string> 去重后的有效 supplier_id 列表
     */
    private function findMatchedSupplierIds(array $params, string $keyword): array
    {
        $query = Db::table('crm_order_item')->alias('oi')
            ->join('crm_client_order o', 'oi.order_id = o.id', 'INNER');

        $query->where('o.check_status', '=', 2)
            ->where('o.is_deleted', '=', 0);
        $this->applyTimeFilter(
            $query,
            (string)($params['timebucket'] ?? ''),
            (string)($params['at_time'] ?? ''),
            (string)($params['month_keys'] ?? '')
        );
        $query->where('oi.supplier_name', 'like', "%{$keyword}%");
        $query->where('oi.supplier_id', '<>', '');

        $ids = (array)$query->field('oi.supplier_id')->select();

        return $this->extractDistinctNonEmptyIds($ids, 'supplier_id');
    }

    /**
     * 从行级结果集中提取指定字段的去重、非空值列表（PHP 层去重，不在 SQL 层 GROUP BY）。
     *
     * @param array $rows select() 返回的行数组
     * @param string $field 需要提取的字段名
     * @return array<int, string>
     */
    private function extractDistinctNonEmptyIds(array $rows, string $field): array
    {
        $set = [];
        foreach ($rows as $row) {
            $val = trim((string)($row[$field] ?? ''));
            if ($val !== '') {
                $set[$val] = true;
            }
        }
        return array_keys($set);
    }

    /**
     * 统一产品名称规范化：仅 trim，不做模糊/包含/相似度合并。
     */
    private function normalizeProductName($name): string
    {
        return trim((string)$name);
    }

    /**
     * keyword 未匹配到任何明细时的空结果（产品排行）。
     */
    private function buildEmptyProductRankResult(): array
    {
        return [
            'list' => [],
            'total' => 0,
            'summary' => [
                'product_count' => 0,
                'qty' => 0,
                'total_price' => 0,
                'purchase_price' => 0,
                'profit' => 0,
            ],
        ];
    }

    /**
     * keyword 未匹配到任何 supplier_id 时的空结果（供应商排行），避免 "IN ()" 空集合查询。
     */
    private function buildEmptySupplierRankResult(): array
    {
        return [
            'list' => [],
            'total' => 0,
            'summary' => [
                'supplier_count' => 0,
                'product_count' => 0,
                'qty' => 0,
                'total_price' => 0,
                'purchase_price' => 0,
                'profit' => 0,
            ],
        ];
    }

    /**
     * 按规范化产品名称分组聚合（产品排行 / 供应商→产品下钻）。
     *
     * 分组键：normalizeProductName(product_name)；空名称归入「未分类产品」。
     * 利润经 resolveLineProfit() 读取 allocated_profit。
     * 结果不依赖 product_id 作为唯一键。
     * 单数 order_count：同一分组内按订单主键去重；同一订单多条同产品明细只计 1。
     * 去重集合仅作内部辅助，不写入返回结果。
     *
     * @param array $rows fetchAllocatedRows() 返回的行级数据
     * @return array<int, array>
     */
    private function aggregateRowsByProductName(array $rows): array
    {
        $aggregated = [];
        $orderIdSets = [];
        foreach ($rows as $row) {
            $groupKey = $this->normalizeProductName($row['product_name'] ?? '');

            if (!isset($aggregated[$groupKey])) {
                $aggregated[$groupKey] = [
                    'product_name' => $groupKey !== '' ? $groupKey : self::UNCLASSIFIED_PRODUCT_NAME,
                    'qty' => 0.0,
                    'total_price' => 0.0,
                    'purchase_price' => 0.0,
                    'profit' => 0.0,
                ];
                $orderIdSets[$groupKey] = [];
            }

            $aggregated[$groupKey]['qty'] += (float)($row['qty'] ?? 0);
            $aggregated[$groupKey]['total_price'] += (float)($row['total_price'] ?? 0);
            $aggregated[$groupKey]['purchase_price'] += (float)($row['purchase_price'] ?? 0);
            $aggregated[$groupKey]['profit'] += $this->resolveLineProfit($row);

            $dedupeKey = $this->resolveOrderCountDedupeKey($row);
            if ($dedupeKey !== '') {
                $orderIdSets[$groupKey][$dedupeKey] = true;
            }
        }

        foreach ($aggregated as $groupKey => &$item) {
            $item['total_price'] = round($item['total_price'], 2);
            $item['purchase_price'] = round($item['purchase_price'], 2);
            $item['profit'] = round($item['profit'], 2);
            $item['order_count'] = (int)count($orderIdSets[$groupKey] ?? []);
        }
        unset($item);

        return array_values($aggregated);
    }

    /**
     * 产品单数去重键。
     *
     * 真实 fetchRows() 路径在 INNER JOIN 下必含 oi.order_id 与 o.id，二者等价。
     * 优先使用 order_id，缺失时回退 o_id。若二者均无效，不把所有异常行合并成虚假的 1 单：
     * 改用 item_id 作为逐行唯一键；item_id 也缺失则该行不计入单数（销量等累加不受影响）。
     */
    private function resolveOrderCountDedupeKey(array $row): string
    {
        $orderId = (int)($row['order_id'] ?? 0);
        if ($orderId <= 0) {
            $orderId = (int)($row['o_id'] ?? 0);
        }
        if ($orderId > 0) {
            return 'o:' . $orderId;
        }

        $itemId = (int)($row['item_id'] ?? 0);
        if ($itemId > 0) {
            return 'i:' . $itemId;
        }

        return '';
    }

    /**
     * 按指定 ID 字段分组聚合（主要用于 supplier_id）。
     *
     * 展示名称口径：由于 fetchRows() 已按 o.order_time desc, o.id desc 排序，
     * 遍历中一个分组第一次遇到的非空名称即为"当前筛选范围内最近一笔审核通过订单"的快照名称；
     * 若最近一笔为空，会继续向后（更早的订单）寻找第一个非空名称；整组都为空则使用占位名称。
     *
     * 可选按 $distinctField 统计组内不同值数量（去重、忽略空值），
     * 用于供应商排行的 product_count：当 $distinctField 为 product_name 时按 normalizeProductName 去重。
     *
     * @param array $rows fetchRows() 返回的行级数据（须已按最近订单在前排序）
     * @param string $groupField 分组字段：supplier_id
     * @param string $nameField 展示名称字段：supplier_name
     * @param string $unclassifiedName 分组ID为空时的展示名称
     * @param string|null $distinctField 需要在组内去重计数的字段（如 product_name），不需要则传 null
     * @param string|null $distinctCountKey 去重计数结果写入的字段名（如 product_count）
     * @return array<int, array>
     */
    private function aggregateRows(
        array $rows,
        string $groupField,
        string $nameField,
        string $unclassifiedName,
        ?string $distinctField = null,
        ?string $distinctCountKey = null
    ): array {
        $aggregated = [];
        $distinctSets = [];
        foreach ($rows as $row) {
            $groupKey = trim((string)($row[$groupField] ?? ''));

            if (!isset($aggregated[$groupKey])) {
                $name = trim((string)($row[$nameField] ?? ''));
                $aggregated[$groupKey] = [
                    $groupField => $groupKey,
                    $nameField => $name !== '' ? $name : $unclassifiedName,
                    'qty' => 0.0,
                    'total_price' => 0.0,
                    'purchase_price' => 0.0,
                    'profit' => 0.0,
                ];
                if ($distinctField !== null) {
                    $distinctSets[$groupKey] = [];
                }
            } elseif ($aggregated[$groupKey][$nameField] === $unclassifiedName) {
                // 最近一笔订单的名称为空时，继续向后（更早订单）寻找第一个非空名称
                $name = trim((string)($row[$nameField] ?? ''));
                if ($name !== '') {
                    $aggregated[$groupKey][$nameField] = $name;
                }
            }

            $aggregated[$groupKey]['qty'] += (float)($row['qty'] ?? 0);
            $aggregated[$groupKey]['total_price'] += (float)($row['total_price'] ?? 0);
            $aggregated[$groupKey]['purchase_price'] += (float)($row['purchase_price'] ?? 0);
            $aggregated[$groupKey]['profit'] += $this->resolveLineProfit($row);

            if ($distinctField !== null) {
                if ($distinctField === 'product_name') {
                    $distinctVal = $this->normalizeProductName($row[$distinctField] ?? '');
                } else {
                    $distinctVal = trim((string)($row[$distinctField] ?? ''));
                }
                if ($distinctVal !== '') {
                    $distinctSets[$groupKey][$distinctVal] = true;
                }
            }
        }

        foreach ($aggregated as $groupKey => &$item) {
            $item['total_price'] = round($item['total_price'], 2);
            $item['purchase_price'] = round($item['purchase_price'], 2);
            $item['profit'] = round($item['profit'], 2);
            if ($distinctField !== null && $distinctCountKey !== null) {
                $item[$distinctCountKey] = count($distinctSets[$groupKey] ?? []);
            }
        }
        unset($item);

        return array_values($aggregated);
    }

    /**
     * 统计已聚合产品名称列表中有效（非「未分类产品」）分组数量。
     *
     * @param array $list aggregateRowsByProductName() 返回的完整聚合列表（分页前）
     */
    private function countValidProductNameGroups(array $list): int
    {
        $count = 0;
        foreach ($list as $item) {
            $name = (string)($item['product_name'] ?? '');
            if ($name !== '' && $name !== self::UNCLASSIFIED_PRODUCT_NAME) {
                $count++;
            }
        }
        return $count;
    }

    /**
     * 统计已聚合分组列表中，分组字段（如 supplier_id）为非空的分组数量，
     * 即"未分类"分组不计入。用于 summary 中的 supplier_count。
     *
     * @param array $list aggregateRows() 返回的完整聚合列表（分页前）
     * @param string $groupField 分组字段名
     */
    private function countValidGroups(array $list, string $groupField): int
    {
        $count = 0;
        foreach ($list as $item) {
            if (trim((string)($item[$groupField] ?? '')) !== '') {
                $count++;
            }
        }
        return $count;
    }

    /**
     * 统计行级数据中规范化产品名称的去重（忽略空名称）数量。
     * 用于供应商排行 summary 的 product_count。
     *
     * @param array $rows fetchRows() / fetchAllocatedRows() 返回的行级数据
     */
    private function countDistinctProductNames(array $rows): int
    {
        $set = [];
        foreach ($rows as $row) {
            $val = $this->normalizeProductName($row['product_name'] ?? '');
            if ($val !== '') {
                $set[$val] = true;
            }
        }
        return count($set);
    }

    /**
     * 基于完整聚合列表（分页前）汇总 qty/total_price/purchase_price/profit，
     * 保证 summary 反映"当前筛选条件下的完整统计结果"，而不是分页后的当前页数据。
     * 汇总包含全部分组（含"未分类产品/供应商"），与各排行接口自身的汇总口径一致。
     *
     * @param array $list aggregateRows() 返回的完整聚合列表（分页前）
     * @return array{qty: float, total_price: float, purchase_price: float, profit: float}
     */
    private function buildSummaryTotals(array $list): array
    {
        $summary = [
            'qty' => 0.0,
            'total_price' => 0.0,
            'purchase_price' => 0.0,
            'profit' => 0.0,
        ];
        foreach ($list as $item) {
            $summary['qty'] += (float)($item['qty'] ?? 0);
            $summary['total_price'] += (float)($item['total_price'] ?? 0);
            $summary['purchase_price'] += (float)($item['purchase_price'] ?? 0);
            $summary['profit'] += (float)($item['profit'] ?? 0);
        }
        $summary['total_price'] = round($summary['total_price'], 2);
        $summary['purchase_price'] = round($summary['purchase_price'], 2);
        $summary['profit'] = round($summary['profit'], 2);

        return $summary;
    }

    /**
     * 单行明细的利润取值（唯一的利润口径入口）。
     *
     * 正式统计只读 allocateProfitToRows() 写入的 allocated_profit（来自 crm_client_order.profit
     * 按整张订单完整明细固定分摊）。sub_profit 仅保留查询字段供排查，不作为正式利润来源。
     */
    private function resolveLineProfit(array $row): float
    {
        return (float)($row['allocated_profit'] ?? 0);
    }

    /**
     * 排序 + 分页（内存分页：分组后的产品/供应商数量级有限，与 DataStatistics 现有的
     * 同类排行/汇总接口一致，不做数据库层分页）。
     *
     * 默认排序字段：qty desc（销量最多的排前面）。
     *
     * product_count 字段仅存在于供应商排行（每行自带 product_count）；order_count 仅存在于
     * 产品名聚合行。产品-供应商明细等接口的行数据没有这些字段。
     * 排序字段虽已加入全局白名单，但若当前列表行不包含该字段
     * （即当前接口场景不支持该排序），安全降级为默认 qty desc，
     * 不产生 "Undefined index" 提示，也不按 0 处理导致排序结果失真。
     */
    private function sortAndPaginate(array $list, array $params): array
    {
        $sortField = in_array($params['sort_field'] ?? '', self::SORT_FIELD_WHITELIST, true)
            ? $params['sort_field']
            : self::DEFAULT_SORT_FIELD;

        if ($sortField !== self::DEFAULT_SORT_FIELD && !array_key_exists($sortField, $list[0] ?? [])) {
            $sortField = self::DEFAULT_SORT_FIELD;
        }

        $sortOrder = strtolower((string)($params['sort_order'] ?? 'desc')) === 'asc' ? 'asc' : 'desc';

        usort($list, function ($a, $b) use ($sortField, $sortOrder) {
            $result = ($a[$sortField] ?? 0) <=> ($b[$sortField] ?? 0);
            return $sortOrder === 'asc' ? $result : -$result;
        });

        $total = count($list);

        $page = max(1, (int)($params['page'] ?? 1));
        $limit = (int)($params['limit'] ?? 0);
        if ($limit > 0) {
            $offset = ($page - 1) * $limit;
            $list = array_slice($list, $offset, $limit);
        }

        return [
            'list' => array_values($list),
            'total' => $total,
        ];
    }

    /**
     * 时间筛选：优先级 month_keys > at_time > timebucket > 默认当月。
     * 固定作用于 o.order_time，与 DataStatistics / OrderProductProfitAllocationService 现有口径一致。
     * （因 DataStatistics.php 的同名方法为私有且禁止修改该文件，此处按相同逻辑独立实现。）
     */
    private function applyTimeFilter($query, string $timebucket = '', string $at_time = '', string $month_keys = '')
    {
        $fieldExpr = 'o.order_time';

        $monthRanges = $this->parseMonthKeysToRanges($month_keys);
        if (!empty($monthRanges)) {
            $query->where(function ($monthOrQuery) use ($monthRanges, $fieldExpr) {
                foreach ($monthRanges as $idx => $range) {
                    if ($idx === 0) {
                        $monthOrQuery->where(function ($subQuery) use ($fieldExpr, $range) {
                            $subQuery->where($fieldExpr, '>=', $range['start'])->where($fieldExpr, '<=', $range['end']);
                        });
                    } else {
                        $monthOrQuery->whereOr(function ($subQuery) use ($fieldExpr, $range) {
                            $subQuery->where($fieldExpr, '>=', $range['start'])->where($fieldExpr, '<=', $range['end']);
                        });
                    }
                }
            });
            return $query;
        }

        $dateRange = $this->parseCustomDateRange($at_time);
        if (!empty($dateRange)) {
            return $query->where($fieldExpr, '>=', $dateRange[0] . ' 00:00:00')->where($fieldExpr, '<=', $dateRange[1] . ' 23:59:59');
        }

        $bucketRange = $this->resolveTimebucketDateRange($timebucket);
        return $query->where($fieldExpr, '>=', $bucketRange['start'])->where($fieldExpr, '<=', $bucketRange['end']);
    }

    /**
     * 解析 month_keys（逗号分隔的 "YYYY-MM" 列表）为日期区间数组。
     */
    private function parseMonthKeysToRanges(string $month_keys = ''): array
    {
        $month_keys = trim($month_keys);
        if ($month_keys === '') {
            return [];
        }

        $items = explode(',', $month_keys);
        $ranges = [];
        $seen = [];
        foreach ($items as $item) {
            $monthKey = trim((string)$item);
            if ($monthKey === '' || isset($seen[$monthKey])) {
                continue;
            }
            if (!preg_match('/^\d{4}-(0[1-9]|1[0-2])$/', $monthKey)) {
                continue;
            }
            $monthStartTs = strtotime($monthKey . '-01 00:00:00');
            if ($monthStartTs === false) {
                continue;
            }
            $ranges[] = [
                'key' => $monthKey,
                'start' => date('Y-m-01 00:00:00', $monthStartTs),
                'end' => date('Y-m-t 23:59:59', $monthStartTs),
            ];
            $seen[$monthKey] = true;
        }

        return $ranges;
    }

    /**
     * 解析 at_time 为 [startDate, endDate]，支持 "YYYY-MM-DD,YYYY-MM-DD" 与 "YYYY-MM-DD - YYYY-MM-DD"。
     */
    private function parseCustomDateRange(string $at_time = ''): array
    {
        $at_time = trim((string)$at_time);
        if ($at_time === '') {
            return [];
        }

        $startDate = '';
        $endDate = '';
        if (strpos($at_time, ',') !== false) {
            $dateParts = explode(',', $at_time, 2);
            $startDate = trim((string)($dateParts[0] ?? ''));
            $endDate = trim((string)($dateParts[1] ?? ''));
        } elseif (strpos($at_time, ' - ') !== false) {
            $dateParts = explode(' - ', $at_time, 2);
            $startDate = trim((string)($dateParts[0] ?? ''));
            $endDate = trim((string)($dateParts[1] ?? ''));
        }

        $isValidDate = function ($date) {
            $dt = \DateTime::createFromFormat('Y-m-d', (string)$date);
            return $dt && $dt->format('Y-m-d') === $date;
        };

        if ($startDate === '' || $endDate === '' || !$isValidDate($startDate) || !$isValidDate($endDate)) {
            return [];
        }
        if ($startDate > $endDate) {
            $tmp = $startDate;
            $startDate = $endDate;
            $endDate = $tmp;
        }

        return [$startDate, $endDate];
    }

    /**
     * timebucket 转换为 [startDatetime, endDatetime]，统一补齐 00:00:00 / 23:59:59。
     */
    private function resolveTimebucketDateRange(string $timebucket = ''): array
    {
        $bucket = strtolower(trim((string)$timebucket));
        if ($bucket === '' || $bucket === 'custom') {
            $bucket = 'month';
        }

        switch ($bucket) {
            case 'today':
                $startTs = strtotime(date('Y-m-d') . ' 00:00:00');
                $endTs = strtotime(date('Y-m-d') . ' 23:59:59');
                break;
            case 'yesterday':
                $startTs = strtotime(date('Y-m-d', strtotime('-1 day')) . ' 00:00:00');
                $endTs = strtotime(date('Y-m-d', strtotime('-1 day')) . ' 23:59:59');
                break;
            case 'week':
                $startTs = strtotime('monday this week');
                $endTs = strtotime('sunday this week');
                if ($startTs !== false) {
                    $startTs = strtotime(date('Y-m-d', $startTs) . ' 00:00:00');
                }
                if ($endTs !== false) {
                    $endTs = strtotime(date('Y-m-d', $endTs) . ' 23:59:59');
                }
                break;
            case 'year':
                $year = date('Y');
                $startTs = strtotime($year . '-01-01 00:00:00');
                $endTs = strtotime($year . '-12-31 23:59:59');
                break;
            case 'last month':
            case 'last_month':
                $monthTs = strtotime(date('Y-m-01', strtotime('-1 month')) . ' 00:00:00');
                $startTs = strtotime(date('Y-m-01 00:00:00', $monthTs));
                $endTs = strtotime(date('Y-m-t 23:59:59', $monthTs));
                break;
            case 'month':
            default:
                $monthTs = strtotime(date('Y-m-01') . ' 00:00:00');
                $startTs = strtotime(date('Y-m-01 00:00:00', $monthTs));
                $endTs = strtotime(date('Y-m-t 23:59:59', $monthTs));
                break;
        }

        if ($startTs === false || $endTs === false) {
            $monthTs = strtotime(date('Y-m-01') . ' 00:00:00');
            $startTs = strtotime(date('Y-m-01 00:00:00', $monthTs));
            $endTs = strtotime(date('Y-m-t 23:59:59', $monthTs));
        }

        return [
            'start' => date('Y-m-d H:i:s', $startTs),
            'end' => date('Y-m-d H:i:s', $endTs),
        ];
    }
}
