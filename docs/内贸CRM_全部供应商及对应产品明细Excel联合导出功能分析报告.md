# 内贸CRM——全部供应商及对应产品明细 Excel 联合导出功能分析报告

> **阶段**：第一阶段（只读分析）  
> **报告日期**：2026-12-14  
> **性质**：不修改任何业务代码 / 数据库 / 权限 / 依赖；仅新增本 Markdown 报告  
> **分析基准**：当前工作区最新代码（含已上线的供应商/产品排行 Excel 导出及 P1/P2 安全修复）  
> **结论先行**：**具备进入第二阶段的条件**。推荐在不改正式利润分摊口径的前提下，新增独立 Service 批量两级聚合方法 + 独立 Controller 联合导出接口 + 中间栏绿色导出按钮；复用现有 P2 权限与 `outputRankXlsxFile()` 安全下载链路；严格单工作表 12 列方案 A。

---

## 1. 本次需求理解

在「供应链管理 → 供应链分析 → **供应商排行**」模式下，于中间「产品排行」标题右侧新增绿色「导出Excel」按钮。该按钮与左侧原有导出按钮职责不同：

| 按钮 | 导出内容 |
|---|---|
| 左侧 `#scExportSupplierExcelBtn` | 仅完整供应商排行榜（现有 6 列） |
| 中间新增（建议 `#scExportSupplierProductDetailExcelBtn`） | **全部**符合顶部已生效条件的供应商 + **每一家**对应的全部产品，单工作表 **12 列**横向联合明细 |

核心约束：

1. 覆盖左侧全部分页，不依赖当前选中供应商、当前页 DOM、右侧前三产品。
2. 内部关联键：`supplier_id` → 规范化 `product_name`；Excel 不输出供应商 ID 列。
3. 同时继承顶部已生效排序与中间已生效排序（忽略草稿）。
4. 严格复用正式订单利润分摊，禁止另起一套利润算法。
5. 仅供应商排行模式显示；不实现「产品→供应商」反向联合导出。
6. 本阶段只分析，不实施。

---

## 2. 当前项目最新代码状态

### 2.1 重点文件（已核对）

| 文件 | 状态 |
|---|---|
| `application/admin/view/supply_chain/index.html` | 三栏布局、中间独立排序、左右共用左侧导出按钮与 Blob 下载 |
| `application/admin/controller/SupplyChain.php` | `exportSupplierRank` / `exportProductRank` + P2 + P1 安全输出 |
| `application/admin/service/SupplyChainService.php` | 供应商/产品排行、下钻、正式利润分摊、两阶段 keyword |

### 2.2 已上线能力（与历史报告一致）

- 左侧供应商排行全量 6 列 Excel（`exportSupplierRank`）
- 左侧产品排行全量 5 列 Excel（`exportProductRank`）
- 共用左侧绿色按钮 + `state.exporting`
- 中间产品独立排序（草稿/生效分离）
- 切换供应商保留中间排序；右侧主要产品八种排序联动
- Excel P2：`canExportSupplierRank()` → `SupplyChain/index`
- Excel P1：`createSecureTempFilePath` / `registerSupplierRankTempFileCleanup` / `outputRankXlsxFile` / `clearOutputBuffersSafely`

### 2.3 依赖与运行参数（本机实测）

| 项 | 值 | 来源 |
|---|---|---|
| PhpSpreadsheet | **1.29.11** | `vendor/composer/installed.json`；`composer.json` 约束 `^1.29` |
| PHP `memory_limit` | **256M** | 本机 `php -r ini_get` |
| PHP `max_execution_time` | **0**（CLI 无限制；Web/FPM 以实际 php.ini 为准） | 本机 CLI |
| 前端导出超时 | **120000 ms** | `EXPORT_FETCH_TIMEOUT_MS` |

### 2.4 历史报告参考

已存在于 `docs/`：供应商/产品 Excel 实施与 P1 修复、中间独立排序实施报告等。本报告以**当前代码**为准，不依赖未落地的旧实现。

---

## 3. 当前三栏页面结构

路径：`application/admin/view/supply_chain/index.html`

| 栏 | CSS | 职责 |
|---|---|---|
| 左 | `.sc-col-left` 36% | 排行榜 + 分页(50) + 绿色导出 |
| 中 | `.sc-col-mid` 34% | 下钻列表 +（供应商模式）中间排序工具栏 |
| 右 | `.sc-col-right` 30% | 详情摘要 + 主要产品/供应商 Top3 |

中间标题区现状（约 233–237 行）：

```html
<div class="sc-col-header">
    <span class="sc-col-title" id="scMidTitle">供应商排行</span>
    <span class="sc-col-subtitle" id="scMidSubtitle"></span>
</div>
```

`#scMidSubtitle` 在选中后显示「当前供应商：XXX」（`renderMidPane`），未分类时清空并提示不可下钻。

左侧导出按钮已用 `flex-shrink: 0`；中间标题区目前无导出按钮。

---

## 4. 新增中间导出按钮推荐位置及布局

### 4.1 推荐 DOM

```html
<button type="button"
        class="btn btn-success btn-sm"
        id="scExportSupplierProductDetailExcelBtn"
        title="导出全部供应商及对应产品明细"
        disabled
        style="display:none;">
    <i class="bi bi-file-earmark-excel"></i> 导出Excel
</button>
```

- 文字、绿色样式、图标与左侧 `#scExportSupplierExcelBtn` 一致。
- 仅供应商模式 `display`；产品模式隐藏。

### 4.2 推荐结构（局部 Flex，不改三栏比例）

```html
<div class="sc-col-header sc-col-header-mid">
    <div class="sc-col-header-left">
        <span class="sc-col-title" id="scMidTitle">产品排行</span>
        <span class="sc-col-subtitle" id="scMidSubtitle"></span>
    </div>
    <button id="scExportSupplierProductDetailExcelBtn" ...></button>
</div>
```

建议 CSS（分析方案，本阶段不改代码）：

```css
.sc-col-header-mid { align-items: center; }
.sc-col-header-left {
    flex: 1; min-width: 0;
    display: flex; align-items: baseline; gap: 8px;
}
.sc-col-header-mid .sc-col-subtitle {
    max-width: none; flex: 1; min-width: 0; /* 覆盖原 max-width:60% 若冲突 */
}
#scExportSupplierProductDetailExcelBtn { flex-shrink: 0; white-space: nowrap; }
```

原则：标题固定、供应商名省略、按钮不挤进排序工具栏（排序仍在下方 `#scMidSortBar`）。

### 4.3 初始禁用

与左侧类似：首次加载 / `leftTotal===0` / `leftLoading` / `exporting` 时禁用。详见第 26 节。

---

## 5. 左侧完整供应商查询链路

### 5.1 前端

1. `applyQuery()` / `resetFilters()` / 翻页 → 写入已生效 `state.*`
2. `loadLeftRank()` → `POST API.supplierRank`（`SupplyChain/getSupplierRankData`）
3. 参数：`buildLeftQueryParams()` = 时间 + keyword + `sort_field/order` + `page/limit=50`
4. 结果写入 `state.leftList` / `state.leftTotal`，`leftReady=true`

### 5.2 Controller

`getSupplierRankData()` → `collectCommonParams()` → `SupplyChainService::getSupplierRank($params)`

### 5.3 Service：`getSupplierRank()`（约 127–161 行）

```text
keyword 非空
  → findMatchedSupplierIds()          // 阶段1：supplier_name LIKE，时间+审核口径一致
  → 无匹配则 buildEmptySupplierRankResult()
  → extraWhere: supplier_id IN (...)
→ fetchAllocatedRows($params, $extraWhere)
→ aggregateRows(..., supplier_id, supplier_name, 未分类供应商, product_name→product_count)
→ buildSummaryTotals + summary.supplier_count / product_count
→ sortAndPaginate($list, $params)
```

**要点**：

- `summary.supplier_count`：**不含**「未分类供应商」（`countValidGroups` 要求 `supplier_id` 非空）。
- `list` / `total`：**含**未分类分组（若存在明细）。
- 顶部「供应商数」卡片不能作为联合导出供应商分组数的唯一依据；应以 **`total`（分页前 list 长度）** 为准。
- 导出供应商排行时：`page=1, limit=0` 取全量，与本需求「全部分页」一致。

---

## 6. 中间供应商产品下钻查询链路

### 6.1 前端

- 有效选中：`hasValidMidSelection()`（有 `selectedId` 且非未分类）
- `loadMidDrillDown()` → `POST API.supplierProducts`
- 参数：`buildDrillDownParams('supplier_id', selectedId)`  
  - 时间：顶部已生效  
  - 排序：`state.midSortField` / `state.midSortOrder`（**已生效**，非草稿）  
  - **不传 keyword**（下钻不按产品名再筛）

### 6.2 Controller：`getSupplierProducts()`（约 177–207 行）

```php
$supplierId = trim((string)Request::param('supplier_id', ''));
if ($supplierId === '') {
    return json(['code' => -200, 'msg' => 'supplier_id 不能为空', ...]);
}
```

**未分类供应商无法走现有下钻接口**——这是联合导出若采用「循环下钻」会漏数据的直接原因之一。

### 6.3 Service：`getProductBreakdownBySupplier()`（约 221–238 行）

```text
fetchAllocatedRows(params, supplier_id = X)
→ aggregateRowsByProductName(rows)
→ summary.product_count = 有效产品名数量（不含「未分类产品」）
→ sortAndPaginate
```

与左侧供应商排行共享同一套：`fetchRows` → `allocateProfitToRows` → 聚合辅助方法。

---

## 7. 正式订单利润分摊执行链路

权威注释见 `SupplyChainService` 文件头（约 39–50 行）及下列方法：

| 步骤 | 方法 | 作用 |
|---|---|---|
| 1 | `fetchRows()` | 审核通过(`check_status=2`) + `order_time` 时间筛选 + extraWhere；取明细含 `o.profit` |
| 2 | `fetchAllocatedRows()` | `allocateProfitToRows(fetchRows(...))` |
| 3 | `allocateProfitToRows()` | 收集 order_id → `loadFullOrderItemsForAllocation`（**整单全部明细，不带产品/供应商筛选**）→ `buildItemAllocatedProfitMap` |
| 4 | `allocateOrderProfitToItems()` | 按金额/数量/条数分摊；前 N-1 条 `round(.,2)`，最后一条吸收尾差 |
| 5 | `resolveLineProfit()` | 聚合只读 `allocated_profit`，**不用** `sub_profit` |

**关键保证（代码明确）**：

> keyword / product_name / supplier_id 筛选只决定哪些明细进入结果集，**不改变整单固定分摊结果**（分母始终是整张订单完整明细）。

因此：跨供应商订单在「先筛供应商再分摊」时，只要仍走 `allocateProfitToRows`，分摊金额与「全量再筛」一致。

---

## 8. 供应商与产品的内部关联依据

| 维度 | 分组键 | 展示名 |
|---|---|---|
| 供应商 | `trim(oi.supplier_id)`；空 → 未分类组 | 最近订单快照 `supplier_name`（`aggregateRows` 遍历规则） |
| 产品 | `normalizeProductName` = `trim(product_name)`；空 →「未分类产品」 | 规范化名或占位名 |

联合导出内部必须：

```text
supplier_id (含空串未分类)
  └── normalizeProductName(product_name)
```

禁止仅用供应商名称做唯一键（同名不同 ID 必须分行；同名产品跨供应商必须分行）。

Excel 仍只输出确定的 12 列；排名连续编号用于人工区分同名供应商。

---

## 9. 现有供应商关键字筛选规则

`findMatchedSupplierIds()`（约 505–523 行）：

1. 与 `fetchRows` 相同：`check_status=2` + `applyTimeFilter`
2. `oi.supplier_name LIKE %keyword%`
3. `oi.supplier_id <> ''`（未分类不进 keyword 匹配）
4. PHP 层去重非空 `supplier_id`

随后 `getSupplierRank` 用 `supplier_id IN (...)` 拉取这些 ID 的**全部**时间范围内明细（不再对产品名 LIKE）。

联合导出必须继承该两阶段规则：**keyword 筛供应商，不筛产品名**。

---

## 10. 未分类供应商及未分类产品处理方案

### 10.1 代码事实

| 问题 | 结论 | 依据 |
|---|---|---|
| 未分类供应商分组键 | `supplier_id === ''` | `aggregateRows` + `UNCLASSIFIED_SUPPLIER_NAME` |
| 未分类产品规范化名 | trim 后空 → 展示「未分类产品」 | `aggregateRowsByProductName` |
| 是否进左侧排行 | **是**（有明细则出现） | `getSupplierRank` 聚合含空 ID |
| 是否进顶部供应商数 | **否** | `countValidGroups` |
| 是否有真实明细 | **可能有** | 空 `supplier_id` 的 `crm_order_item` |
| 现有下钻接口 | **拒绝**空 `supplier_id` | `getSupplierProducts` Controller |
| 批量按空 ID 分组再 `aggregateRowsByProductName` | **可行** | Service 下钻方法本身可接受空 ID，仅 Controller 拦截 |

### 10.2 推荐方案（待第二阶段确认）

**推荐 A（首选）**：联合导出**保留**未分类供应商分组；在批量内存聚合中对其产品明细正常展开（含「未分类产品」行）。不调用 `getSupplierProducts` 接口，因而不受 Controller 空 ID 拦截。

- A～F：与左侧供应商排行该行一致（含「未分类供应商」名称与汇总）。
- G～L：有明细则写出；产品排名在该组内从 1 编号。

**不推荐**：循环调用现有下钻接口并静默跳过未分类——会造成排行有、导出无，违反「完整排行榜不得静默遗漏」。

**特殊空明细**：若某供应商汇总行存在但组内无产品行（理论上同批 `rows` 聚合不应出现；若防御性遇到），保留一行 A～F，G～L 留空，**不虚构**产品。并在完整性校验中单独计数 `empty_product_supplier_rows`。

---

## 11. 单工作表 12 列 Excel 字段映射（方案 A，已确认）

| 列 | 表头 | 来源 |
|---|---|---|
| A | 供应商排名 | 供应商全量排序后连续 1..N |
| B | 供应商名称 | 供应商聚合 `supplier_name` |
| C | 产品数 | 供应商聚合 `product_count`（有效产品名数，不含未分类产品计数口径） |
| D | 供应商销量 | `qty` |
| E | 供应商销售额 | `total_price` |
| F | 供应商利润 | `profit` |
| G | 产品排名 | **该供应商内部** 1..M |
| H | 产品名称 | 产品聚合 `product_name` |
| I | 产品销量 | `qty` |
| J | 产品销售额 | `total_price` |
| K | 产品采购成本 | `purchase_price` |
| L | 产品利润 | `profit` |

同一供应商多产品时，A～F 在每行**重复填写**，不合并单元格。

文件名建议：`供应商及产品明细排行_YYYYMMDD_HHmmss.xlsx`  
ASCII：`supplier_product_detail_rank_YYYYMMDD_HHmmss.xlsx`  
工作表名：`供应商及产品明细`

---

## 12. 供应商汇总字段重复显示的说明

A～F 为供应商级汇总，按产品明细行重复：

- **禁止**对 C/D/E/F 跨行直接 SUM（会重复累计）。
- I～L 为产品级指标，同口径下可 SUM。

建议在 C1、D1、E1、F1 增加 PhpSpreadsheet Comment：

> 供应商汇总值按产品明细重复显示，请勿直接跨行求和。

不增加合计行、额外工作表或额外字段。

---

## 13. Excel 格式、冻结区域及自动筛选方案

复用 PhpSpreadsheet 1.29.11，真正 XLSX（禁止 CSV/HTML 改后缀）。

| 项 | 方案 |
|---|---|
| 表头 | 第 1 行 12 列名称；加粗居中 |
| A1:F1 | 浅蓝背景（建议 RGB `DDEBF7`） |
| G1:L1 | 浅绿背景（建议 RGB `E2EFDA`） |
| 冻结 | `$sheet->freezePane('C2');` |
| 筛选 | `setAutoFilter('A1:L'.$lastDataRow)` |
| 排名/产品数 | 整数数值 |
| 名称 | `DataType::TYPE_STRING`（防公式注入、保留前导零；不加单引号前缀） |
| 销量格式 | `#,##0.####`（与现网一致） |
| 金额/利润 | `#,##0.00` |
| 列宽 | A12 B40 C10 D16 E20 F20 G12 H30 I14 J18 K18 L18（可微调） |
| 临时文件前缀 | 新建 `scspd_`；保留 `scsr_` / `scpr_` |

---

## 14. 顶部及中间两套独立排序参数设计

### 14.1 前端状态（已存在）

| 状态 | 用途 |
|---|---|
| `state.sortField` / `state.sortOrder` | 顶部已生效，供应商间排序 |
| `state.midSortField` / `state.midSortOrder` | 中间已生效，供应商内产品排序 |
| `state.midSort*Draft` | 仅 UI；**导出不得读取** |

### 14.2 建议联合导出参数

在现有 `buildRankExportParams()` 之上扩展或新建 `buildSupplierProductDetailExportParams()`：

```javascript
{
  timebucket, at_time, month_keys, keyword,
  sort_field, sort_order,           // 顶部已生效
  mid_sort_field, mid_sort_order    // 中间已生效
}
```

后端白名单：

- 顶部：`qty|product_count|total_price|purchase_price|profit` + `asc|desc`（与 `SORT_FIELD_WHITELIST` 一致）
- 中间：`profit|qty|total_price|purchase_price`（**不含** `product_count`）+ `asc|desc`  
  非法值降级：中间默认 `profit/desc`（与页面 `MID_DEFAULT_*` 一致）

排序语义：

1. 先对供应商列表按顶部字段排序；
2. 再对每家供应商的产品列表按中间字段分别排序；
3. **禁止**把所有产品拉平后做全局产品排序。

---

## 15. 全部供应商及对应产品的批量获取方案（推荐）

### 推荐新增 Service 公开方法

```php
/**
 * @return array{
 *   list: array<int, array>,  // 展开后的联合行（或供应商嵌套结构，由实现选定）
 *   supplier_count: int,      // 与 getSupplierRank total 对齐的分组数
 *   detail_count: int,        // 展开明细行数
 *   ...
 * }
 */
public function getSupplierProductDetailRank(array $params = []): array
```

### 推荐算法（方案二）

```text
1. 与 getSupplierRank 相同处理 keyword → matchedIds / extraWhere
2. rows = fetchAllocatedRows($params, $extraWhere)   // 一次主查询 + 分批整单分摊
3. suppliers = aggregateRows(rows, supplier_id, ...) // 与左侧汇总一致
4. 按 supplier_id 将 rows 分桶
5. 每桶 products = aggregateRowsByProductName(bucketRows)
6. sortAndPaginate(suppliers, 顶部排序, limit=0)
7. 对每个供应商 products：sortAndPaginate(products, 中间排序映射为 sort_field/order, limit=0)
8. 展开为联合行：supplier_rank + 供应商字段重复 + product_rank + 产品字段
```

数据结构建议（Service 返回嵌套，Controller 展开写 Excel 亦可）：

```php
[
  'suppliers' => [
    [
      'supplier_id' => '...',
      'supplier_name' => '...',
      'product_count' => 7,
      'qty' => ..., 'total_price' => ..., 'purchase_price' => ..., 'profit' => ...,
      'products' => [ ['product_name'=>..., 'qty'=>..., ...], ... ],
    ],
    ...
  ],
  'total_suppliers' => N,
  'total_details' => M,
]
```

---

## 16. 逐供应商查询与批量聚合的性能对比

### 方案一：循环 `getProductBreakdownBySupplier`

对每家供应商：

- 1 次 `fetchRows`（带 supplier_id）
- 1～多批 `loadFullOrderItemsForAllocation`（按涉及订单数）

粗估 338 家：≥338 次主查询 + 数百次分摊明细查询；CPU/DB/内存峰值与超时风险高。  
另：空 `supplier_id` 无法走 Controller 下钻 → **未分类必然缺口**（除非额外旁路）。

### 方案二：单次（或少量）基础明细 + 内存两级聚合

- keyword 时 +1 次 ID 预查
- 1 次主 `fetchRows`
- `ceil(distinct_order_ids/500)` 次整单明细加载（与**一次** `getSupplierRank` 同量级）
- PHP 聚合/排序/展开

与现有单次供应商全量导出同阶 DB 成本，额外主要是内存中的产品分组与更大 XLSX。

**推荐方案二。**

---

## 17. 是否存在 N+1 重复查询问题

**是。** 若第二阶段采用方案一循环下钻，则明确存在 N+1（更准确是 N 次完整「查询+整单分摊」）。  
方案二通过复用已有 `fetchAllocatedRows` / `loadFullOrderItemsForAllocation` 批处理，避免该问题。

---

## 18. 推荐的新增 Service 方法设计

| 方法 | 动作 |
|---|---|
| `getSupplierProductDetailRank(array $params): array` | **新增**公开方法 |
| `fetchAllocatedRows` / `aggregateRows` / `aggregateRowsByProductName` / `sortAndPaginate` / `findMatchedSupplierIds` / `allocateProfitToRows` 等 | **直接复用**，保持 private，行为不变 |
| `getSupplierRank` / `getProductBreakdownBySupplier` | **原则上不改**公开行为 |

可选私有小辅助（仅当避免复制粘贴必要时）：

- `sortListInMemory(array $list, string $field, string $order): array` —— 从 `sortAndPaginate` 抽出排序段；**若抽取，必须回归现有排行/下钻排序**。优先在新方法内调用 `sortAndPaginate(..., ['limit'=>0, 'sort_field'=>..., 'sort_order'=>...])` 两次，**零改动**旧方法。

中间排序字段传入建议：Controller 把 `mid_sort_field/order` 写入 `$params`，Service 内分别读取；顶部仍用 `sort_field/order`。

---

## 19. 批量统计与原有下钻统计一致性证明

在相同时间/keyword/supplier 范围下：

| 断言 | 理由 |
|---|---|
| 供应商 A～F ≡ `getSupplierRank` 全量对应行 | 同一 `fetchAllocatedRows` + 同一 `aggregateRows` |
| 某 `supplier_id` 的产品列表 ≡ `getProductBreakdownBySupplier` | 同一批已分摊行按该 ID 过滤后，同一 `aggregateRowsByProductName` |
| 利润口径一致 | 均只读 `allocated_profit`；分母均为整单完整明细 |
| 名称口径一致 | 同一 `normalizeProductName` / 供应商快照名规则 |

**证明方式（第二阶段）**：对抽样供应商对比 JSON 下钻与批量结果字段；对全量对比 `total_suppliers` 与 `getSupplierRank.total`。

### 合理容差

组级 `round(., 2)` 后：

- `sum(产品.qty)` 应 **等于** 供应商 `qty`（qty 未在组级额外制造不一致源，除浮点外应精确）
- `sum(产品.total_price/purchase_price/profit)` 与供应商汇总可能出现 **分位舍入差**（`sum(round)` vs `round(sum)`）

校验建议：金额/利润允许 `abs(diff) <= max(0.01, 0.01 * product_rows)` 或按项目既有习惯记录，**不得为凑等式改统计**。

另：`product_count`（有效名）可能 **小于** 产品明细行数（含「未分类产品」时）——与页面左侧「产品数」和下钻 summary 口径一致，属预期。

---

## 20. 跨供应商订单利润分摊风险分析

**风险场景**：订单含供应商 A、B 明细；若在分摊前丢掉 B 的明细并错误地用「当前结果集」当成分母，会把本应属 B 的利润摊给 A。

**现有防护**：`allocateProfitToRows` 对结果中出现的每个 `order_id` 再查**完整**订单明细做分母（`loadFullOrderItemsForAllocation`），与筛选子集无关。

**方案二安全前提**：

1. 必须继续调用 `fetchAllocatedRows`（或等价：`fetchRows` + `allocateProfitToRows`），禁止自写利润。
2. keyword 的 `supplier_id IN` 可保留（与 `getSupplierRank` 相同）；分摊仍拉整单。
3. **禁止**在 SQL 层用「仅当前导出供应商的明细」替换整单分母。
4. **禁止**用 `total_price - purchase_price` 或 `sub_profit` 冒充正式利润。

结论：按推荐方案复用现链，跨供应商分摊风险**可控且与现网一致**。

---

## 21. 数据完整性及汇总校验方案

| 校验 | 规则 |
|---|---|
| 供应商完整性 | `count(suppliers) === getSupplierRank(limit=0).total` |
| 非仅顶部数 | 不以 `summary.supplier_count` 为唯一标准（会少未分类） |
| 对应关系 | 每条明细的产品仅来自其 `supplier_id` 桶 |
| 同名产品 | 跨供应商分别保留 |
| A～F | 对齐供应商排行字段 |
| G～L | 对齐该供应商下钻字段（排序按中间条件） |
| 行数 | `detail_count = Σ(每供应商产品行数) + 空产品保留行`；**≠** 顶部全局去重产品数 |
| XLSX 上限 | `detail_count + 1 > 1048576` → 明确失败，禁止截断成功 |

本地只读基准：若 Web/DB 可用，抽样对比；本阶段以静态代码证明为主，**真实大数据性能标注为尚未验证**。

---

## 22. 新增 Controller 导出接口设计

建议新增：

```php
public function exportSupplierProductDetailRank()
```

建议流程（对齐现有两个 export）：

```text
canExportSupplierRank()          // 最先
检查 PhpSpreadsheet 类存在
收集参数（含 mid_sort_*）+ 强制 page=1,limit=0
service->getSupplierProductDetailRank($params)
空数据 → JSON 404
完整性 / 行数上限校验
buildSupplierProductDetailSpreadsheet(...)
createSecureTempFilePath('scspd_')
registerSupplierRankTempFileCleanup($tmp)
Writer::save → disconnect
outputRankXlsxFile($tmp, '供应商及产品明细排行', 'supplier_product_detail_rank')
catch: headers_sent 则 exit；否则 JSON
finally: unlink 兜底
```

- **不改** `exportSupplierRank` / `exportProductRank` 的地址与行为。
- 复杂聚合不进 Controller；Controller 只编排。
- `collectCommonParams()` 可不改；联合导出方法内单独 `Request::param('mid_sort_field/order')` 并入 `$params`，减少对原接口影响。

---

## 23. 现有 P2 权限复用方案

直接复用：

- `canExportSupplierRank()`（约 501–535 行）
- `resolveSupplyChainIndexRuleId()`（约 540–555 行）

规则：`aid===1` 放行；否则动态查 `auth_rule.href ∈ {SupplyChain/index, supplychain/index}`，校验用户组 `rules` 包含该 ID。节点缺失/规则异常 → 拒绝。

**不做**：新 auth_rule、改 auth_group、改 Common.php、写死 ID、信客户端 uid。

无权限返回 JSON 403，且必须在统计/建表之前；前端已有 JSON/HTML 误下载防护。

---

## 24. P1/P2 安全文件输出及资源清理复用方案

可直接复用（无需复制第三套输出逻辑）：

| 方法 | 用途 |
|---|---|
| `createSecureTempFilePath($prefix)` | 系统临时目录 + `tempnam`；联合导出传 `scspd_` |
| `registerSupplierRankTempFileCleanup` | 创建成功后立即注册 shutdown |
| `outputRankXlsxFile` | fopen→清缓冲→headers→禁缓存→fpassthru→unlink→exit |
| `clearOutputBuffersSafely` | 缓冲轮次保护 |
| `toExportFloat` | 数值写入 |

注意：`exit` 时外层 `finally` 不一定执行——成功路径依赖 `outputRankXlsxFile` 内 unlink + shutdown；外层 `finally` 仅异常兜底。联合导出必须沿用该模式，**禁止**回退到「仅靠 finally 删文件」。

---

## 25. 前端下载机制复用方案

现有 `exportRankExcel()` 已具备：fetch POST、AbortController 120s、JSON/HTML 识别、Blob/ZIP 签名、Content-Disposition、Object URL、finally 恢复。

推荐最小改动：

1. 将「发请求→校验→下载」抽成 `runRankExcelDownload({url, postData, fallbackName})`，或给 `exportRankExcel` 增加可选 `exportType`。
2. 左侧仍走 product/supplier 原接口。
3. 中间按钮调用联合接口 + 专用 fallback 文件名。
4. **不要**复制第三套完整下载代码。

`buildRankExportFallbackName` 扩展 `supplier_product_detail` 前缀，或新建 `buildSupplierProductDetailFallbackName()`。

---

## 26. 左侧与中间共用导出状态方案

### 26.1 状态

```javascript
state.exporting       // 已有，继续共用
state.exportingType   // 建议新增：'' | 'left' | 'supplier_product_detail'
```

互斥：任一导出进行中，两个按钮均禁用；进行中的那个显示「导出中...」。

### 26.2 `syncExportButtonState` 扩展逻辑

```text
leftBtn:
  exporting → disabled；若 exportingType==='left' 显示导出中，否则保持默认文案但 disabled
  else → !leftLoading && leftReady && leftTotal>0

detailBtn:  // 仅供应商模式可见
  mode!=='supplier' → hide
  exporting → disabled；exportingType===detail 时显示导出中
  else → !leftLoading && leftReady && leftTotal>0
  // 不依赖 selectedId / midList / midLoading / 是否未分类
```

中间下钻 loading **不应**阻止联合导出（全量统计不依赖当前 mid 请求）。

### 26.3 快照

点击时固定：`exportType`、URL、postData（含两套排序）、fallbackName。  
导出中切换模式/筛选：已发出请求继续完成；finally 按**当前**页面状态刷新按钮显隐/可用性，不得无脑 `disabled=false`。

---

## 27. 导出模式及筛选参数快照方案

与现网左侧导出一致，并增加：

| 快照项 | 来源 |
|---|---|
| 导出类型 | `supplier_product_detail` |
| URL | `API.exportSupplierProductDetailRank`（新增） |
| 顶部时间/keyword/排序 | 已生效 state |
| 中间排序 | `midSortField/Order` 已生效 |
| fallback 文件名 | 联合明细专用 |

测试关注：导出过程中切模式、改顶部/中间、翻页、点另一导出按钮、响应头缺文件名时用快照 fallback。

---

## 28. 性能、内存及超时风险分析

| 项 | 分析 |
|---|---|
| 方案二 DB 次数 | 与单次全量供应商排行同阶（+ keyword 预查） |
| 重复分摊 | 仅一次 `allocateProfitToRows` |
| 内存 | 基础明细行 + 聚合 + 12 列 Spreadsheet；大于 5/6 列导出 |
| `memory_limit` | CLI 见 256M；Web 需按正式环境确认（**未在本阶段压测**） |
| 前端 120s | 对中等规模通常够用；超大规模可能不够，失败提示缩小范围 |
| Nginx/FPM | 未改配置；若网关超时早于 PHP，需运维侧已知晓（本阶段不改） |
| 多用户 | `state.exporting` 仅页面级，**非**服务器全局锁 |
| 异步队列 | **不需要**引入 Redis/Supervisor/任务表（在方案二可接受规模下） |
| 行数保护 | 按展开明细行数 + 表头 vs 1048576 |

建议日志字段（对齐现有 info 风格）：`supplier_count, detail_count, allocated_rows, stat_ms, build_ms, total_ms, file_size, peak_mem`——不写完整经营明细。

**本阶段未做真实 300+ 供应商压测，性能结论为工程推断。**

---

## 29. 原有两个 Excel 导出功能回归保护方案

| 保护点 | 做法 |
|---|---|
| 接口 URL | 不改 `exportSupplierRank` / `exportProductRank` |
| 6 列 / 5 列建表 | 不改 `buildSupplierRankSpreadsheet` / `buildProductRankSpreadsheet` 业务逻辑 |
| 临时前缀 | 继续 `scsr_` / `scpr_` |
| 权限/清理 | 共用方法保持签名兼容 |
| 前端左侧按钮 | 行为不变；仅扩展 sync 以感知联合导出互斥 |
| 回归 | 第二阶段执行 I 组清单 |

---

## 30. 预计最小修改文件清单

| # | 文件 | 预计变更 |
|---|---|---|
| 1 | `application/admin/view/supply_chain/index.html` | 中间按钮、局部 CSS、API、参数、下载复用、双按钮状态 |
| 2 | `application/admin/controller/SupplyChain.php` | `exportSupplierProductDetailRank` + `buildSupplierProductDetailSpreadsheet` |
| 3 | `application/admin/service/SupplyChainService.php` | `getSupplierProductDetailRank`（复用私有方法） |

**原则上不修改**：Common.php、库表/数据、auth_*、Composer/vendor、公共静态资源、Redis/Supervisor/Nginx/PHP 配置、其它业务模块。

超出范围时须在实施报告说明原因与更小替代方案。

---

## 31. 第二阶段具体实施步骤（待指令后执行）

1. Service：实现 `getSupplierProductDetailRank`，单测/脚本或手工对比抽样供应商与 `getProductBreakdownBySupplier`。
2. Controller：新导出接口 + 12 列建表 + 复用安全输出；参数白名单含 `mid_sort_*`。
3. 视图：中间按钮与布局；`syncExportButtonState` / 下载复用 / 互斥状态。
4. 本地：权限账号、未分类、双重排序、原两导出回归。
5. 记录性能日志字段；确认临时文件无残留。
6. 输出实施报告；**不擅自 Git 提交/部署**（除非用户另行要求）。

---

## 32. 本地测试及回归测试清单

### A 组：按钮及界面

- A01～A07：模式显隐、双按钮样式位置、不挡供应商名、不影响排序栏与三栏宽度。

### B 组：完整数据导出

- B01～B11：&lt;50 / &gt;50 / &gt;300 家；任意分页与选中；全量供应商与全量产品；无漏行截断。

### C 组：对应关系

- C01～C10：一对多、跨供应商同名产品、同名供应商不同 ID、排名规则、未分类、空明细。

### D 组：双重排序及筛选

- D01～D11：顶/中字段与方向组合；草稿未查询；时间与 keyword；重置。

### E 组：统计一致性

- E01～E10：与排行/下钻对比；跨供应商分摊；规范化与快照；小数/零/负利润；舍入容差。

### F 组：Excel 格式

- F01～F16：真 XLSX、12 列、色区分、冻结 C2、筛选、类型、公式注入、WPS/Excel、SUM。

### G 组：权限及安全

- G01～G11：超管/有权/无权/未登录；权限早于统计；临时文件；禁缓存。

### H 组：并发及性能

- H01～H13：双按钮互斥；导出中改条件；快照文件名；超时恢复；行数上限；耗时内存（能测则记）。

### I 组：原有功能回归

- I01～I14：两原导出、分页、中间排序、右侧联动、模式切换、requestSeq、无脏改库/权限/vendor、Diff 范围。

---

## 33. 已知风险、技术阻塞点及待确认事项

| # | 事项 | 说明 |
|---|---|---|
| 1 | 未分类导出口径 | 推荐批量保留；需业务确认是否接受与「页面不可下钻」并存 |
| 2 | 表头批注 | C～F 批注文案是否采用第 12 节建议 |
| 3 | 大数据内存/超时 | 正式环境 300+ 供应商 × 多产品尚未实测 |
| 4 | 舍入容差 | sum(产品利润) 与供应商利润可能差几分 |
| 5 | `product_count` vs 明细行数 | 含未分类产品时不相等，属现口径 |
| 6 | Web `max_execution_time` / Nginx | CLI 为 0；Web 以服务器为准，本阶段未改配置 |
| 7 | 是否抽取 `sortAndPaginate` | 推荐不抽，直接复用 `limit=0` 调用 |

**无阻塞项**：PhpSpreadsheet 已装；P2/P1 可复用；统计链路可批量对齐。

---

## 34. 是否具备进入第二阶段的条件

**具备。**

前提：用户审核本报告后，明确发出第二阶段实施指令；并确认未分类处理采用推荐 A（批量保留）。

---

## 附：方法处置一览（实施对照）

### 可直接复用

- Service：`fetchAllocatedRows`、`fetchRows`、`allocateProfitToRows`、`loadFullOrderItemsForAllocation`、`allocateOrderProfitToItems`、`findMatchedSupplierIds`、`normalizeProductName`、`aggregateRows`、`aggregateRowsByProductName`、`sortAndPaginate`、`resolveLineProfit`、`applyTimeFilter`、常量 `UNCLASSIFIED_*` / `SORT_FIELD_WHITELIST`
- Controller：`canExportSupplierRank`、`resolveSupplyChainIndexRuleId`、`createSecureTempFilePath`、`registerSupplierRankTempFileCleanup`、`outputRankXlsxFile`、`clearOutputBuffersSafely`、`toExportFloat`
- 前端：`exportRankExcel` 下载主干（建议参数化）、`parseRankExportFilename`、`triggerRankExcelDownload`、`looksLikeXlsxZip`、`buildTimeParams`、已生效 mid/top state

### 需要新增

- Service：`getSupplierProductDetailRank`
- Controller：`exportSupplierProductDetailRank`、`buildSupplierProductDetailSpreadsheet`
- 视图：中间按钮 DOM/CSS、API URL、联合导出参数构建、双按钮 sync、`exportingType`（建议）

### 可能需最小调整

- 前端：`syncExportButtonState`、`exportRankExcel`（或抽取公共 download）
- Controller：联合导出内扩展参数收集（可不改 `collectCommonParams` 签名）

### 必须保持不变

- `getSupplierRank` / `getProductRank` / 两个 breakdown 公开语义
- `exportSupplierRank` / `exportProductRank` 字段与 URL
- 正式利润分摊算法与审核/时间口径
- auth 数据与 Common.php、依赖与服务器配置

---

## 附：关键代码位置索引

| 主题 | 位置 |
|---|---|
| 利润分摊总述 | `SupplyChainService.php` L39–50, L250–353, L442–491 |
| 供应商排行 | L127–161 |
| 产品下钻 | L221–238 |
| keyword 两阶段 | L505–523 |
| 产品名规范化 | L547–550 |
| 聚合 | L599–711 |
| 排序分页 | L818–848 |
| 下钻拒绝空 ID | `SupplyChain.php` L177–182 |
| 导出与 P2/P1 | `SupplyChain.php` L215–473, L501–916 |
| 中间排序/导出前端 | `index.html` midSort*、`buildDrillDownParams`、`exportRankExcel`、`syncExportButtonState` |

---

**本阶段结束：仅完成只读分析与本报告撰写，未修改任何业务代码。等待第二阶段实施指令。**
