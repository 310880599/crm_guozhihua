# 内贸CRM——产品排行榜全部分页数据Excel导出功能分析报告

> **报告日期**：2026-12-09  
> **阶段**：第一阶段（只读分析，未修改任何现有业务代码、数据库、权限记录或第三方依赖）  
> **分析对象**：河南豫工机械内贸版 CRM「供应链管理 → 供应链分析 → 产品排行」  
> **核心结论**：`SupplyChainService::getProductRank()` 已原生支持 `limit=0` 全量返回，无需修改 Service 与数据库；前后端均可高比例复用已上线的供应商排行导出机制（含 P2 权限、P1/P2 临时文件清理与响应安全机制、fetch + Blob 下载与状态保护）。预计仅需最小修改 **2 个业务文件**（`SupplyChain.php` 与 `index.html`），**具备进入第二阶段实施的条件**。

---

## 一、本次需求理解

在「供应链管理 → 供应链分析」页面中，目前已上线「供应商排行」模式的绿色「导出Excel」功能（全部分页导出、真 `.xlsx`、P2 权限、公式注入保护、P1/P2 资源清理与响应安全修复），正式环境运行稳定。

本次需求是将该成熟能力扩展至「产品排行」模式：

1. **入口一致**：在产品排行模式下，左侧「产品排行」标题右上角显示绿色「导出Excel」按钮，与供应商排行模式**共用同一个按钮**，视觉与交互保持一致。
2. **全量分页导出**：无论用户当前停留在第几页（如第 1 页、第 5 页或第 12 页），点击导出均导出符合顶部**已生效**筛选和排序条件的**全部产品排行记录**（以完整排行结果的 `total` 和 `list` 为准，包含「未分类产品」分组，不以顶部「产品数」截断）。
3. **严格字段边界**：仅导出左侧产品排行榜的 **5 列**（排名、产品名称、销量、销售额、利润），生成真正 `.xlsx` 文件，支持 Microsoft Excel 与 WPS 打开、编辑、求和、排序、筛选与透视。
4. **明确不导出**：中间供应商排行、中间产品排行、右侧当前产品/供应商详情、顶部汇总卡片、订单明细、产品主档资料。
5. **零回归**：严格保护已上线的供应商排行导出及供应链分析现有全部交互与统计口径。

---

## 二、当前项目最新代码状态

经只读核查当前工作区（2026-12-09）：

- **Git 状态**：工作区干净（`git status --short` 无未提交修改），最近提交为 `3f08e11`（`供应商分析的供应商排行的下面左边第1列供应商排行增加了一个excel导出按钮`），已包含供应商排行导出及 P1/P2 资源清理与响应安全修复后的最新代码。
- **运行环境（本地 CLI）**：`PHP 7.4.3 (cli)`，`php -l application/admin/controller/SupplyChain.php` 语法检查通过（No syntax errors detected）。
- **核心业务文件状态**：
  - `application/admin/view/supply_chain/index.html`：共 1466 行，含三栏工作台、模式切换、供应商导出按钮及 `fetch + Blob` 导出实现。
  - `application/admin/controller/SupplyChain.php`：共 660 行，含 `exportSupplierRank()`、P2 权限校验、6 列建表与 P1/P2 修复后的安全下载及清理逻辑。
  - `application/admin/service/SupplyChainService.php`：共 1020 行，含 `getProductRank()`、`getSupplierRank()`、`sortAndPaginate()` 及完整利润分摊逻辑。
- **历史参考报告**：位于 `docs/` 目录下（均已核对，本次分析以最新代码为准，不沿用 P1/P2 修复前旧逻辑）。

---

## 三、产品排行与供应商排行的共用页面结构

`application/admin/view/supply_chain/index.html` 为两种模式共用模板，三栏布局中左侧区域结构如下：

```html
<!-- application/admin/view/supply_chain/index.html L215-L231 -->
<div class="sc-col sc-col-left">
    <div class="sc-col-header">
        <span class="sc-col-title" id="scLeftTitle">产品排行</span>
        <button type="button"
                class="btn btn-success btn-sm"
                id="scExportSupplierExcelBtn"
                style="display:none;">
            <i class="bi bi-file-earmark-excel"></i> 导出Excel
        </button>
    </div>
    <div class="sc-col-body" id="scLeftBody"></div>
    <div class="sc-col-pager" id="scLeftPager" style="display:none;">
        ...
    </div>
</div>
```

配套样式（L109-L112）：

```css
.sc-col-left .sc-col-header { align-items: center; }
#scExportSupplierExcelBtn { flex-shrink: 0; white-space: nowrap; }
```

可见：
- 两种模式共用同一个 `.sc-col-left .sc-col-header` 标题栏。
- 左侧标题 `#scLeftTitle` 由 `renderLeftPane()`（L810）根据 `isProductMode()` 动态切换为「产品排行」或「供应商排行」。
- 按钮已具备防换行与垂直居中样式，共用按钮不会破坏现有 `36% / 34% / 30%` 三栏布局。

---

## 四、产品排行榜完整查询链路

当前产品排行分页数据的完整调用链路如下：

1. **前端请求**：`index.html` 中 `loadLeftRank()`（L680-L729）在 `isProductMode() === true` 时 POST 请求 `API.productRank`（`SupplyChain/getProductRankData`），携带 `buildLeftQueryParams()`（含 `timebucket`、`at_time`、`month_keys`、`keyword`、`sort_field`、`sort_order`、`page`、`limit: 50`）。
2. **控制器转发**：`SupplyChain::getProductRankData()`（L75-L100）调用 `collectCommonParams()` 收集参数，实例化 `SupplyChainService` 并调用 `getProductRank($params)`，返回 `{code: 0, data: list, count: total, summary: summary}`。
3. **服务层统计**：`SupplyChainService::getProductRank(array $params = [])`（L84-L112）：
   - 若 `$keyword !== ''`，追加条件 `['oi.product_name', 'like', '%' . $keyword . '%']`（L87-L91）。
   - 调用 `fetchAllocatedRows($params, $extraWhere)`（L93）：
     - `fetchRows()`（L270-L301）：`crm_order_item oi INNER JOIN crm_client_order o ON oi.order_id = o.id`，固定 `o.check_status = 2`，应用 `applyTimeFilter()`（优先级 `month_keys > at_time > timebucket > 默认本月`），按 `o.order_time desc, o.id desc` 排序。
     - `allocateProfitToRows()`（L314-L355）：提取订单 ID，按每批 500 单通过 `loadFullOrderItemsForAllocation()` 拉取整张订单全部明细，按 `total_price -> qty -> 条数平均` 将 `crm_client_order.profit` 固定分摊到每条明细 `allocated_profit`（最后一条吸收尾差，支持 0 利润与负利润）。
   - 若 `keyword` 非空且明细为空，返回空结果 `buildEmptyProductRankResult()`（L94-L96）。
   - 调用 `aggregateRowsByProductName($rows)`（L98，实现见 L599-L629）：按 `trim(product_name)` 规范化分组，空名称归入 `'未分类产品'`，汇总 `qty`、`total_price`、`purchase_price`、`profit`（仅读取 `allocated_profit`）。
   - 计算 `summary`（L100-L107）：`product_count` 通过 `countValidProductNameGroups($list)` 统计有效产品数（不含「未分类产品」）；金额/销量/成本/利润包含全部分组。
   - 调用 `sortAndPaginate($list, $params)`（L109）完成全量排序和分页切片，返回 `list`、`total`、`summary`。

---

## 五、`limit=0` 获取全部产品排行数据的真实代码依据

在 `application/admin/service/SupplyChainService.php` 中，`getProductRank()` 在 L109 调用 `sortAndPaginate($list, $params)`，其实际代码如下（L818-L848）：

```php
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
```

**代码依据结论**：
1. `sortAndPaginate()` 仅在 `$limit > 0` 时执行 `array_slice()`；当控制器服务端强制设置 `$params['page'] = 1; $params['limit'] = 0;` 后，直接返回**完整排序后的 `$list`** 与完整分组数 `$total = count($list)`。
2. 若前端意外传入产品排行不存在的排序字段（如供应商专用的 `product_count`），L824-L826 会自动检测 `!array_key_exists($sortField, $list[0] ?? [])` 并安全降级为 `qty`，不会触发 Undefined index 错误。
3. `$result['total']` 与 `$result['list']` 包含「未分类产品」分组（若存在），而 `$result['summary']['product_count']` 不包含「未分类产品」；因此导出逻辑必须以 `$result['list']` 与 `$result['total']` 为准，不得使用 `summary.product_count` 判断或截断行数。
4. **结论**：`SupplyChainService::getProductRank($params)` 已完全支持全量获取，**无需修改 `SupplyChainService.php`**。

---

## 六、产品排行五个 Excel 字段及对应关系

核对前端左栏渲染代码（`index.html` L820-L845）与 Service 聚合输出（`SupplyChainService.php` L606-L625）：

- 前端产品排行表头：`排名 | 产品名称 | 销量 | 销售额 | 利润`
- Service 单行结构：`['product_name', 'qty', 'total_price', 'purchase_price', 'profit']`

据此确定产品排行 Excel 严格输出 **5 列（A~E）**：

| Excel 列 | 表头名称 | Service 字段 | 写入类型 | 数字格式 / 对齐 | 建议列宽 |
|---|---|---|---|---|---|
| A | 排名 | 完整排序结果连续编号（`1..N`） | `DataType::TYPE_NUMERIC`（int） | 默认整数 / 右对齐 | 8 |
| B | 产品名称 | `product_name`（空值兜底 `'未分类产品'`） | `DataType::TYPE_STRING`（纯文本） | 文本 / 左对齐 | 30 |
| C | 销量 | `qty`（经 `toExportFloat()`） | `DataType::TYPE_NUMERIC`（float） | `#,##0.####` / 右对齐 | 14 |
| D | 销售额 | `total_price`（经 `toExportFloat()`） | `DataType::TYPE_NUMERIC`（float） | `#,##0.00` / 右对齐 | 16 |
| E | 利润 | `profit`（经 `toExportFloat()`） | `DataType::TYPE_NUMERIC`（float） | `#,##0.00` / 右对齐 | 16 |

其他规范：
- **工作表名称**：`产品排行`
- **中文文件名**：`产品排行_YYYYMMDD_HHmmss.xlsx`（使用服务器当前时区 `date('Ymd_His')`）
- **ASCII 备用文件名**：`product_rank_YYYYMMDD_HHmmss.xlsx`
- **基础样式**：`A1:E1` 表头加粗、浅灰底 `#F2F2F2`、水平垂直居中；冻结首行 `freezePane('A2')`；自动筛选 `setAutoFilter('A1:E' . $lastDataRow)`。
- **明确不输出**：产品 ID、供应商名称、供应商数量、产品数、采购成本（仅支持作为排序条件）、合计行、顶部汇总卡片、额外工作表。
- **特别注意列范围差异**：与供应商排行（`A1:F`，销量在 D 列、金额在 E:F 列）不同，产品排行为 `A1:E`，销量在 C 列、金额在 D:E 列，不可混用样式范围。

---

## 七、现有供应商 Excel 导出机制复用分析

现有 `SupplyChain.php` 已具备完整的 P1/P2 安全加固导出体系，各环节复用性评估如下：

| 环节 | 现有实现位置 | 复用结论 |
|---|---|---|
| P2 权限校验 | `canExportSupplierRank()` (L354) / `resolveSupplyChainIndexRuleId()` (L393) | **直接复用**（仅校验 `SupplyChain/index`，与排行模式无关） |
| 依赖检查 | `exportSupplierRank()` (L229-L237) | **复用相同检查逻辑**（PhpSpreadsheet 1.29.11 已安装） |
| 通用参数收集 | `collectCommonParams()` (L335) | **直接复用** |
| 行数上限保护 | `SUPPLIER_RANK_XLSX_MAX_ROWS = 1048576` (L25) | **直接复用**（可沿用或统一命名为 `RANK_XLSX_MAX_ROWS`） |
| 数值安全转换 | `toExportFloat()` (L521) | **直接复用** |
| 安全临时文件路径 | `createSecureTempFilePath(string $prefix)` (L545) | **直接复用**（产品导出传入前缀 `'scpr_'`） |
| 安全下载与清理 | `outputSupplierRankXlsxFile()` (L565) | **参数化复用**（抽离中文/ASCII 文件名前缀参数） |
| 缓冲安全清理 | `clearOutputBuffersSafely()` (L631) | **直接复用** |
| shutdown 兜底清理 | `registerSupplierRankTempFileCleanup()` (L649) | **直接复用**（仅依赖传入 `$tmpFile`） |
| 建表逻辑 | `buildSupplierRankSpreadsheet()` (L416) | **独立保留**；新增 `buildProductRankSpreadsheet()` |

---

## 八、推荐新增产品导出接口方案

在 `application/admin/controller/SupplyChain.php` 新增公开方法：

```php
public function exportProductRank()
```

完整执行链路：

```text
前端 POST SupplyChain/exportProductRank（携带已生效筛选与排序参数快照）
  → 1. P2 权限校验（canExportSupplierRank() / 统一命名），无权限直接返回 403 JSON
  → 2. PhpSpreadsheet 类存在性校验，缺失返回 500 JSON
  → 3. collectCommonParams()，服务端强制 $params['page'] = 1; $params['limit'] = 0;
  → 4. (new SupplyChainService())->getProductRank($params) 获取完整排序结果
  → 5. 校验 $total > 0 且 !empty($list)，否则返回 404 JSON「当前筛选条件下暂无可导出的数据。」
  → 6. 校验 ($total + 1) <= 1048576，超出返回 500 JSON（禁止静默截断）
  → 7. buildProductRankSpreadsheet($list) 生成 5 列 Spreadsheet
  → 8. createSecureTempFilePath('scpr_') 创建系统临时文件并 Writer\Xlsx 保存，随即释放 Spreadsheet/Writer
  → 9. 校验文件大小 > 0，记录运行指标日志（rows/total/stat_ms/build_ms/total_ms/size/peak_mem）
  → 10. 调用共用安全输出方法 outputRankXlsxFile($tmpFile, '产品排行', 'product_rank')
  → 11. catch 异常时若 headers_sent() 则 exit 防止污染流，否则返回 500 JSON；外层 finally 兜底删除临时文件
```

现有 `exportSupplierRank()`、`getProductRankData()`、`getSupplierRankData()` 的接口路径、请求方式及返回结构均保持完全不变。

---

## 九、前端共用一个导出按钮的可行性

经全仓 `Grep` 检索，`#scExportSupplierExcelBtn` 仅在 `application/admin/view/supply_chain/index.html` 内部出现 4 处，无任何跨文件引用：
- L112：CSS 样式 `#scExportSupplierExcelBtn { flex-shrink: 0; white-space: nowrap; }`
- L220：HTML 按钮 DOM `id="scExportSupplierExcelBtn"`
- L545：`syncExportButtonState()` 中 `$('#scExportSupplierExcelBtn')`
- L1438：`bindEvents()` 中点击事件绑定

**可行性与最小修改建议**：
- 两种模式完全适合共用这一个 DOM 按钮，无需新增第二个按钮。
- **DOM ID 处理方案**：
  - **推荐方案（最小改动）**：保留现有 DOM ID `#scExportSupplierExcelBtn`（或按需统一为 `#scExportRankExcelBtn`，两者均只涉及 `index.html` 内部 4 处）。从最小修改原则出发，保留 `#scExportSupplierExcelBtn` 可避免额外样式与选择器改动；若更看重语义清晰，改为 `#scExportRankExcelBtn` 也仅涉及本文件 4 处，风险同样极低。第二阶段可按确认意见择一执行。
- 按钮行为映射：

| 当前模式 `state.mode` | 左侧标题 | 导出按钮 | 点击调用接口 | 导出内容 |
|---|---|---|---|---|
| `product` | 产品排行 | 绿色「导出Excel」 | `SupplyChain/exportProductRank` | 完整产品排行榜（5列） |
| `supplier` | 供应商排行 | 绿色「导出Excel」 | `SupplyChain/exportSupplierRank` | 完整供应商排行榜（6列） |

---

## 十、现有产品模式按钮隐藏及 `leftReady` 限制的代码位置

当前 `application/admin/view/supply_chain/index.html` 中共有 **5 处** 代码显式限制了产品模式导出：

1. **HTML 初始隐藏（L221）**：
   ```html
   id="scExportSupplierExcelBtn"
   style="display:none;">
   ```
2. **按钮显隐与状态控制（`syncExportButtonState()`，L548-L556）**：
   ```javascript
   var show = !isProductMode();
   $btn.css('display', show ? '' : 'none');
   if (!show) { ... return; }
   ```
3. **左栏数据就绪标记（`loadLeftRank()`，L701）**：
   ```javascript
   state.leftReady = !isProductMode();
   ```
   即使产品排行加载成功，当前代码仍将 `state.leftReady` 强制置为 `false`。
4. **导出函数入口拦截与硬编码（`exportSupplierRankExcel()`，L1158-L1201）**：
   - L1158-L1161：`if (isProductMode()) { layer.msg('请先切换到供应商排行模式', {icon: 0}); return; }`
   - L1164：加载中提示文案硬编码为 `'供应商排行加载中，请稍后再导出'`
   - L1174：备用文件名硬编码调用 `buildSupplierExportFallbackName()`（前缀 `'供应商排行_'`）
   - L1201：`fetch(API.exportSupplierRank, fetchOpts)` 硬编码供应商导出接口
5. **接口常量缺失（`API`，L288-L294）**：
   - 仅配置了 `exportSupplierRank`，尚未配置 `exportProductRank`。

---

## 十一、前端导出方法最小通用化方案

在 `application/admin/view/supply_chain/index.html` 中仅做局部通用化，不复制第二套导出代码：

1. **新增接口常量**：
   ```javascript
   exportProductRank: '{:url("SupplyChain/exportProductRank")}',
   exportSupplierRank: '{:url("SupplyChain/exportSupplierRank")}'
   ```
2. **调整按钮显示与就绪状态**：
   - 按钮移除 `style="display:none;"`（建议默认带 `disabled`，避免首屏加载完成前误点）。
   - `syncExportButtonState()` 中取消 `var show = !isProductMode()` 隐藏逻辑，两种模式均保持按钮可见；统一根据 `state.exporting`、`state.leftLoading`、`state.leftReady`、`state.leftTotal > 0` 控制禁用与文案。
   - `loadLeftRank()` 成功分支（L701）将 `state.leftReady = !isProductMode();` 改为 `state.leftReady = true;`。
3. **局部通用化辅助函数**：
   - `buildSupplierExportParams()` → 通用化为 `buildRankExportParams()`（逻辑不变，复用 `buildTimeParams()` + `state.keyword` + `state.sortField` + `state.sortOrder`）。
   - `buildSupplierExportFallbackName()` → 通用化为 `buildRankExportFallbackName(mode)`，按传入 `mode` 生成 `'产品排行_' + ts + '.xlsx'` 或 `'供应商排行_' + ts + '.xlsx'`。
   - `parseSupplierExportFilename(disposition, fallbackName)` → 通用化为 `parseRankExportFilename(disposition, fallbackName)`（复用现有 UTF-8 `filename*` 解析逻辑）。
   - `triggerSupplierExcelDownload(blob, filename)` → 通用化为 `triggerRankExcelDownload(blob, filename)`（逻辑不变）。
   - `exportSupplierRankExcel()` → 通用化为 `exportRankExcel()`：移除产品模式拦截，按发起时快照选择 `exportUrl` 与 `fallbackName`，完整复用 `fetch POST`、`credentials: 'same-origin'`、120s `AbortController`、JSON/HTML 错误识别、非空 Blob 与 ZIP 签名基础检查、`finally` 状态恢复。
4. **事件绑定**：`bindEvents()` 中按钮点击事件仅绑定一次，调用 `exportRankExcel()`，杜绝重复绑定。

---

## 十二、后端辅助方法最小复用方案

明确区分 `application/admin/controller/SupplyChain.php` 中各方法的改动策略，避免大范围重构：

| 方法 / 常量 | 当前位置 | 策略分类 | 具体说明 |
|---|---|---|---|
| `exportSupplierRank()` | L215 | **最小调整（1行）** | 保持接口、权限、6列导出与日志不变；仅将 `outputSupplierRankXlsxFile($tmpFile)` 改为调用共用 `outputRankXlsxFile($tmpFile, '供应商排行', 'supplier_rank')`（或保留旧方法作 1 行转发则 L307 甚至无需改动） |
| `getProductRankData()` / `getSupplierRankData()` 等 | L75-L206 | **保持原样** | 原有分页与下钻 JSON 接口完全不改 |
| `collectCommonParams()` | L335 | **直接复用** | 保持原样 |
| `canExportSupplierRank()` | L354 | **直接复用** | 仅校验 `SupplyChain/index` 页面权限，与模式无关；可直接复用（保持原名最小改动，或微调私有方法名为 `canExportRank()`） |
| `resolveSupplyChainIndexRuleId()` | L393 | **直接复用** | 保持原样 |
| `buildSupplierRankSpreadsheet(array $list)` | L416 | **保持原样** | 专职供应商 6 列建表 |
| `toExportFloat($value)` | L521 | **直接复用** | 保持原样 |
| `createSecureTempFilePath(string $prefix)` | L545 | **直接复用** | 保持原样（产品导出传 `'scpr_'`，供应商保持 `'scsr_'`） |
| `clearOutputBuffersSafely()` | L631 | **直接复用** | 保持原样 |
| `registerSupplierRankTempFileCleanup(string $tmpFile)` | L649 | **直接复用** | 仅按路径清理，与业务模式无关，保持原样即可 |
| `outputSupplierRankXlsxFile(string $tmpFile)` | L565 | **增加参数（最小通用化）** | 通用化为 `outputRankXlsxFile(string $tmpFile, string $cnPrefix, string $asciiPrefix): void`，文件名由服务端传入的固定业务前缀 + 同一次 `date('Ymd_His')` 拼接，**绝不接收前端文件名参数** |
| `exportProductRank()` | — | **新增** | 产品排行全量导出公开接口 |
| `buildProductRankSpreadsheet(array $list)` | — | **新增** | 产品排行 5 列建表私有方法 |

> **附带改进点（零风险）**：原 `outputSupplierRankXlsxFile()` L598-L599 连续调用了两次 `date('Ymd_His')`，通用化时合并为单次 `$timestamp = date('Ymd_His')`，避免跨秒边界时中文名与 ASCII 备用名差 1 秒。

---

## 十三、已生效筛选排序条件复用方案

核查 `index.html` 中顶部筛选与状态管理（L506-L542、L1331-L1383）：

- 顶部输入框与下拉框修改时，**不会**直接写入 `state.timebucket` / `state.at_time` / `state.month_keys` / `state.keyword` / `state.sortField` / `state.sortOrder`；只有在点击「查询」（`applyQuery()`）或「重置」（`resetFilters()`）或切换模式（`switchMode()`）后才更新 `state.*`。
- `buildRankExportParams()`（原 `buildSupplierExportParams()`，L536-L542）严格只读取 `state.*`：
  ```javascript
  function buildRankExportParams() {
      return $.extend({}, buildTimeParams(), {
          keyword: state.keyword || '',
          sort_field: state.sortField || 'qty',
          sort_order: state.sortOrder || 'desc'
      });
  }
  ```
- **覆盖验证**：
  - 时间筛选：本月、今年、上月、今天、昨天、本周、自定义时间 `at_time`、多选月份快捷 `month_keys` 均由 `buildTimeParams()` 准确透传。
  - 产品关键字：`state.keyword` 透传至后端 `oi.product_name LIKE`。
  - 产品排序：支持 `SORT_FIELDS.product` 全部 4 种字段（`qty`、`total_price`、`purchase_price`、`profit`）及 `asc`/`desc`。采购成本排序虽不在 Excel 列中显示，但排序顺序与左栏一致。
  - **隔离保证**：不传 `page` / `limit`，不传 `selectedId` / `selectedRow`，不传 `midSortField` / `midSortOrder`，不读取未点查询的输入框草稿。

---

## 十四、导出模式、接口地址和文件名快照保护

为彻底杜绝「导出期间切换模式导致文件内容与文件名错位」的问题，`exportRankExcel()` 在发起请求前必须将本次导出的所有上下文固化为局部常量快照：

```javascript
var exportMode = isProductMode() ? 'product' : 'supplier';
var exportUrl = exportMode === 'product' ? API.exportProductRank : API.exportSupplierRank;
var postData = buildRankExportParams();
var fallbackName = buildRankExportFallbackName(exportMode);
```

关键保护效果：
1. **产品导出中切到供应商**：`exportUrl` 已锁定为 `API.exportProductRank`，`fallbackName` 已锁定为 `产品排行_YYYYMMDD_HHmmss.xlsx`，服务端返回产品排行 XLSX，下载文件名与内容完全一致。
2. **供应商导出中切到产品**：`exportUrl` 与 `fallbackName` 均锁定为供应商排行，下载结果不受模式切换影响。
3. **导出中修改筛选/排序**：`postData` 为发起时快照，后续筛选变更不影响已发出的请求。
4. **文件名解析兜底**：`parseRankExportFilename(result.disposition, fallbackName)` 优先解析响应头 `Content-Disposition` 中的 `filename*`，解析失败时使用**快照 `fallbackName`**，绝不读取完成时的 `state.mode`。

---

## 十五、两种模式切换及防重复导出方案

继续共用现有三个状态变量（`index.html` L357-L359）：

- `state.exporting`：全局导出互斥锁（同一页面同一时刻仅允许 1 个导出任务）。
- `state.leftLoading`：左栏加载状态。
- `state.leftReady`：左栏当前数据是否已成功就绪。

状态流转保护：
1. **左栏加载保护**：顶部查询、重置、翻页、模式切换均触发 `loadLeftRank()`，开头立即置 `leftLoading = true; leftReady = false; syncExportButtonState();`，禁用导出按钮；只有最新 `seq === state.requestSeq.left` 且 `res.code === 0` 时才置 `leftReady = true` 并刷新按钮状态，旧请求回调会被 `seq` 拦截丢弃。
2. **跨模式并发保护**：产品排行导出中（`state.exporting === true`）切换到供应商排行时，`switchMode()` 调用 `syncExportButtonState()`，因 `state.exporting === true` 优先判断，按钮继续保持禁用并显示「导出中...」，直到前一次导出完成或失败。
3. **完成态安全恢复**：`exportRankExcel()` 的 `finally` 中重置 `state.exporting = false;` 后调用 `syncExportButtonState()`，依据**当前页面最新真实状态**（当前模式是否加载中、是否就绪、是否有数据）重新计算 `disabled`，绝不盲目写 `disabled = false`。

---

## 十六、P2 权限复用方案

继续沿用供应商排行导出已验证的 P2 权限方案：

- 权限判断逻辑位于 `SupplyChain::canExportSupplierRank()`（L354-L388）与 `resolveSupplyChainIndexRuleId()`（L393-L408）：
  - `aid === 1`（超级管理员）：直接放行。
  - `aid <= 0`（未登录）：直接拒绝。
  - 其他账号：动态查询 `auth_rule` 中 `href` 为 `SupplyChain/index` 或 `supplychain/index` 的规则 ID，再联查 `admin` 与 `auth_group.rules` 比对是否包含该节点 ID；节点缺失、权限组为空或查询异常均返回 `false`（不降级放行）。
- 在 `exportProductRank()` 入口**最先执行**权限校验（先于全量统计与 Excel 生成），无权限返回 `{"code":403,"msg":"您没有供应链分析导出权限。"}`。
- 不写死节点 ID，不新增 `auth_rule` / 修改 `auth_group`，不修改 `Common.php`，不信任前端按钮显隐或前端传入的用户/角色参数。

---

## 十七、公式注入及产品名称文本保护

在新增的 `buildProductRankSpreadsheet(array $list)` 中，严格沿用 `buildSupplierRankSpreadsheet()`（L455-L460）的显式文本写入方式：

```php
$productName = trim((string)($item['product_name'] ?? ''));
if ($productName === '') {
    $productName = SupplyChainService::UNCLASSIFIED_PRODUCT_NAME;
}

$sheet->setCellValueExplicit(
    'B' . $rowIndex,
    $productName,
    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_STRING
);
```

保护效果：
- 以 `=`、`+`、`-`、`@` 开头的特殊产品名称（如 `=1+1`、`+ABC`、`-ABC`、`@ABC`）被强制保存为纯文本，不会被 Excel/WPS 解析为公式执行。
- 纯数字前导零产品名称（如 `00123`）完整保留前导零，不会被自动转为数字 `123`。
- 不额外拼接单引号、制表符或空格，不破坏原始产品名称文本。
- 数值列（A 排名、C 销量、D 销售额、E 利润）均以 `DataType::TYPE_NUMERIC` 写入原始数值，不使用前端 `formatMoney()`/`formatQty()` 字符串，保障 `SUM` 求和、数值排序、透视表正常工作。

---

## 十八、P1/P2 临时文件和响应安全机制继承方案

核查 `SupplyChain.php` L269-L325 与 L565-L659，现有 P1/P2 修复后的完整生命周期如下：

1. **临时文件创建**：`createSecureTempFilePath('scpr_')` 在 `sys_get_temp_dir()`（非 Web 公开目录）创建唯一临时文件。
2. **文件写入与内存释放**：`Writer\Xlsx` 保存后立即执行 `$spreadsheet->disconnectWorksheets(); unset($spreadsheet, $writer);`，校验 `filesize($tmpFile) > 0`。
3. **打开句柄先于响应头**：`outputRankXlsxFile()` 先校验 `is_file`、`is_readable`、`filesize > 0`，再 `@fopen($tmpFile, 'rb')` 成功后再准备发送响应头，防止 `fopen` 失败时已切为 Excel 响应头。
4. **缓冲与响应头安全**：调用 `clearOutputBuffersSafely()`（最多 32 轮，遇不可移除缓冲立即失败防死循环）与 `headers_sent()` 检查，避免 JSON/HTML 污染二进制流。
5. **敏感数据禁止缓存**：发送 `Cache-Control: private, no-store, no-cache, must-revalidate, max-age=0`、`Pragma: no-cache`、`Expires: 0`。
6. **四重清理保障（杜绝 exit/finally 漏洞）**：
   - 成功路径：`outputRankXlsxFile()` 内 `finally` 在 **`exit` 之前** 执行 `fclose($fp)` 与 `@unlink($tmpFile)`，再 `exit`。
   - 异常路径（发头前）：抛异常进入外层 `exportProductRank()` 的 `catch` 返回 JSON，外层 `finally` 执行 `@unlink($tmpFile)`。
   - 异常路径（发头后）：外层 `catch` 检测到 `headers_sent()` 后直接 `exit` 不拼 JSON，且 `outputRankXlsxFile()` 内 `finally` 与 shutdown 均会清理临时文件。
   - 连接中断兜底：`registerSupplierRankTempFileCleanup($tmpFile)` 注册 `register_shutdown_function`，仅删除本次 `$tmpFile` 路径，不触碰其他无关临时文件。

> **代码审阅额外发现（潜在优化点，本阶段不修改）**：当前 `registerSupplierRankTempFileCleanup($tmpFile)` 是在 `outputSupplierRankXlsxFile()` 内（L583）注册的；若在 `createSecureTempFilePath()` 创建文件后、`Writer::save()` 阶段发生 PHP Fatal Error（如极端数据 OOM），外层 `finally` 不会执行且 shutdown 尚未注册，可能残留空/半成品临时文件。第二阶段可考虑在 `createSecureTempFilePath()` 成功拿到 `$tmpFile` 后即刻注册 shutdown 清理，或在 `outputRankXlsxFile()` 保持现有一致行为的同时前置注册（重复 `@unlink` 已有 `is_file` 判断，安全无副作用）。

---

## 十九、产品统计口径不变的代码依据

`exportProductRank()` 仅直接调用 `SupplyChainService::getProductRank($params)`，不改写任何 SQL 或聚合逻辑，从而 100% 继承以下现有口径：

- 审核通过订单过滤：`o.check_status = 2`（`SupplyChainService.php` L275）。
- 订单时间字段与优先级：`o.order_time`，`month_keys > at_time > timebucket > 默认本月`（L855-L884）。
- 产品关键字搜索：对 `oi.product_name LIKE '%keyword%'` 过滤明细，再按规范化名称聚合（L87-L91），不与供应商两阶段 ID 搜索混用。
- 产品名称分组与未分类：`normalizeProductName()` 仅做 `trim`（L547-L550），按订单快照名称分组不 JOIN 产品主档，空名称归入 `'未分类产品'`（L606-L607）。
- 正式利润来源：`allocateProfitToRows()`（L314-L355）按整张订单完整明细固定分摊 `crm_client_order.profit` 到 `allocated_profit`，`resolveLineProfit()`（L801-L804）唯一读取 `allocated_profit`，严禁使用 `sub_profit`。
- 并列排序次序：保留 `sortAndPaginate()` 现有 `usort` 行为，不修改共用排序算法。

---

## 二十、性能及资源风险分析

1. **SQL 查询次数**：`getProductRank()` 在分页展示时本身就已拉取完整明细、按 500 单分批查询完整订单项进行利润分摊并内存聚合。导出仅将 `limit` 由 50 改为 0，**不增加任何额外 SQL 查询，无逐产品 N+1 查询**。
2. **与供应商导出对比**：产品排行导出为 5 列（较供应商排行 6 列每行少 1 个单元格）。以正式环境当前约 574 条产品记录（12 页）估算，仅约 2,875 个单元格，内存与耗时与供应商排行属同一量级且单行略轻；未来增长至数千条产品记录时，同步导出依然具备良好可行性。
3. **组件与超时**：直接复用现有 PhpSpreadsheet 1.29.11；前端复用 120 秒 `EXPORT_FETCH_TIMEOUT_MS` 与 `AbortController`，后端生成后立即 `disconnectWorksheets()` 释放内存。
4. **防并发提交**：前后端共用 `state.exporting` 互斥锁，避免同一用户在产品/供应商模式间反复触发并发导出。
5. **未验证声明**：**尚未验证**真实 CRM 业务库在 574 条及数千条产品规模下的实际 `stat_ms`、`build_ms`、`total_ms`、文件字节数与 `peak_mem`（不得虚构数据，第二阶段实施后通过服务端日志 `exportProductRank ok` 实测确认）。

---

## 二十一、供应商 Excel 导出回归保护方案

为确保已上线的供应商排行导出不受影响：

1. `exportSupplierRank()` 接口路径、请求参数、P2 权限、6 列建表 `buildSupplierRankSpreadsheet()`、工作表名「供应商排行」、中文文件名 `供应商排行_YYYYMMDD_HHmmss.xlsx`、ASCII 名 `supplier_rank_YYYYMMDD_HHmmss.xlsx` 均保持原样。
2. `outputRankXlsxFile()` 仅将原硬编码的文件名前缀抽离为必传参数，响应头（`Content-Type`、`Content-Disposition`、禁缓存头、`Content-Length`）、`fopen` 顺序、缓冲清理、exit 前 `unlink` 与 shutdown 清理行为与现网完全一致。
3. 前端供应商模式下的按钮位置/样式、参数快照、中间产品独立排序（`midSortField`/`midSortOrder` 及 Draft）、右侧主要产品 8 种动态排序联动、`requestSeq.left/mid` 防覆盖逻辑均保持原样。
4. `SupplyChainService.php` 零改动，保障两种模式统计与下钻逻辑绝对无回归。

---

## 二十二、预计最小修改文件清单

| 文件路径 | 是否修改 | 预计变更摘要 |
|---|---|---|
| `application/admin/controller/SupplyChain.php` | **修改** | 新增 `exportProductRank()`、`buildProductRankSpreadsheet()`；将 `outputSupplierRankXlsxFile()` 参数化为 `outputRankXlsxFile()` 供两接口共用；复用 P2 权限、`collectCommonParams()`、`toExportFloat()`、`createSecureTempFilePath()`、`clearOutputBuffersSafely()`、shutdown 清理 |
| `application/admin/view/supply_chain/index.html` | **修改** | `API` 新增 `exportProductRank`；共用左侧导出按钮并取消产品模式隐藏；`loadLeftRank()` 放开产品模式 `leftReady = true`；将导出方法与文件名/参数构建函数局部通用化并固化发起时快照 |

**明确不修改**：`SupplyChainService.php`、`Common.php`、`composer.json`、`vendor/`、MySQL 表结构与业务数据、`auth_rule`、`auth_group`、Redis、Supervisor、公共 JS/CSS 及其他 CRM 模块。

---

## 二十三、第二阶段具体实施步骤

待审核确认本报告后，第二阶段按以下顺序最小实施：

1. **后端（`application/admin/controller/SupplyChain.php`）**：
   - 将 `outputSupplierRankXlsxFile(string $tmpFile)` 通用化为 `outputRankXlsxFile(string $tmpFile, string $cnPrefix, string $asciiPrefix)`（统一单次 `date('Ymd_His')`），更新 `exportSupplierRank()` 调用处（并可选前置 shutdown 注册）。
   - 新增 `buildProductRankSpreadsheet(array $list)`，实现 5 列（A~E）表头、样式、`TYPE_STRING` 文本保护、数值格式、冻结首行 `A2` 及 `A1:E` 自动筛选。
   - 新增 `exportProductRank()`，完整复用 P2 权限、依赖检查、`collectCommonParams()`、强制 `page=1, limit=0`、`getProductRank()`、无数据/超行保护、临时文件写入、日志埋点、`outputRankXlsxFile()` 与异常/清理保护。
2. **前端（`application/admin/view/supply_chain/index.html`）**：
   - `API` 新增 `exportProductRank`。
   - 调整左栏导出按钮初始显隐与 `syncExportButtonState()`，使其在 `product` 和 `supplier` 两种模式下共用显示。
   - 修改 `loadLeftRank()` L701 为 `state.leftReady = true;`。
   - 局部通用化 `buildRankExportParams()`、`buildRankExportFallbackName(mode)`、`parseRankExportFilename()`、`triggerRankExcelDownload()`、`exportRankExcel()`，确保发起时固化 `exportMode`、`exportUrl`、`postData`、`fallbackName`，并更新按钮点击事件绑定。
3. **验证与语法检查**：
   - 执行 `php -l application/admin/controller/SupplyChain.php` 及抽取 `<script>` 进行 JS 语法校验。
   - 执行独立非破坏性模拟测试（验证 5 列 XLSX 生成与 `IOFactory::load` 回读、公式注入/前导零、临时文件清理）。
   - 交付用户按第二十四节测试清单进行本地/正式浏览器与 Excel/WPS 验收。

---

## 二十四、测试及回归测试清单

### A 组：产品导出基础功能
- [ ] A01：进入供应链分析默认「产品排行」模式，左栏标题右上角显示绿色「导出Excel」按钮，样式/尺寸/位置与供应商模式一致，未破坏三栏布局。
- [ ] A02：切换到「供应商排行」模式，仍正常显示同一个绿色「导出Excel」按钮，不存在两个按钮。
- [ ] A03：产品排行点击导出，成功下载真正的 `.xlsx` 文件，中文文件名为 `产品排行_YYYYMMDD_HHmmss.xlsx`。
- [ ] A04：使用 Microsoft Excel 与 WPS 正常打开，工作表名称为 `产品排行`，严格仅含 5 列（排名、产品名称、销量、销售额、利润）。

### B 组：全部分页数据
- [ ] B01：少于 50 条数据时导出全部记录，行数与列表一致。
- [ ] B02：正好 50 条数据时导出全部 50 条。
- [ ] B03：超过 50 条数据（多页）及超过 500 条数据（如 574 条/12 页）时，分别在第 1 页、中间页、最后一页点击导出，导出的数据集合完全一致。
- [ ] B04：排名从 1 到 N 连续编号，无遗漏、无重复、无静默截断。
- [ ] B05：存在「未分类产品」分组时正常导出，不以顶部「产品数」卡片截断行数。

### C 组：筛选及排序
- [ ] C01：分别按「本月」「今年」「上月」「自定义时间」「多选月份快捷」查询后导出，结果与页面一致。
- [ ] C02：输入产品名称关键字查询后导出，仅包含匹配产品且为全部分页结果。
- [ ] C03：分别按 4 种排序字段（销量、销售额、采购成本、利润）的升序/降序共 8 种组合查询后导出，排序顺序与左栏一致。
- [ ] C04：修改顶部时间/关键字/排序但**未点击查询**时点击导出，仍按上一次已生效条件导出。
- [ ] C05：点击左侧不同产品行查看详情后导出，不影响全量产品排行榜导出。
- [ ] C06：点击顶部「重置」并加载完成后导出，按重置后条件（本月、无关键字、销量降序）导出。
- [ ] C07：抽样核对 Excel 中产品销量、销售额、利润与左侧产品排行对应行完全一致。

### D 组：Excel 格式及数据安全
- [ ] D01：A~E 表头名称与顺序准确，表头加粗、浅灰底、居中。
- [ ] D02：排名（A）、销量（C）、销售额（D）、利润（E）均为真实数值类型；`SUM` 求和、数值排序、数据透视表正常。
- [ ] D03：小数销量保留原有有效小数精度（`#,##0.####`）；销售额与利润千分位且保留两位小数（`#,##0.00`）；零利润与负利润正常显示并参与计算。
- [ ] D04：首行冻结（`A2`）与自动筛选范围（`A1:E最后一行`）正确。
- [ ] D05：特殊字符产品名称（`=1+1`、`+ABC`、`-ABC`、`@ABC`）及前导零名称（`00123`）保存为纯文本，不触发公式且不丢前导零。
- [ ] D06：生成的 `.xlsx` 可被 PhpSpreadsheet `IOFactory::load` 正常回读验证。

### E 组：权限、异常及模式切换
- [ ] E01：超级管理员（`aid=1`）可正常导出产品排行。
- [ ] E02：拥有 `SupplyChain/index` 页面权限的普通账号可正常导出。
- [ ] E03：无 `SupplyChain/index` 权限的已登录账号直接 POST `SupplyChain/exportProductRank` 返回 403 JSON，不下载文件。
- [ ] E04：未登录状态请求导出接口被拦截，前端识别 HTML 登录页并提示，不下载伪造 `.xlsx`。
- [ ] E05：当前筛选无数据时按钮禁用；直接请求接口返回 404 JSON 提示，不生成空白文件。
- [ ] E06：导出失败或超时后，提示清晰且按钮按当前页面真实状态恢复。
- [ ] E07：快速连续点击导出仅发起 1 次请求；左栏加载中禁用导出；旧左栏 Ajax 回调不会错误恢复按钮。
- [ ] E08：点击产品排行导出后立即切到供应商模式，按钮保持「导出中...」禁用状态，最终下载的仍是**产品排行内容与产品排行文件名**，完成后按供应商模式真实状态恢复按钮。
- [ ] E09：点击供应商排行导出后立即切到产品模式，最终下载的仍是**供应商排行内容与供应商排行文件名**。
- [ ] E10：导出期间修改顶部筛选条件，正在进行的导出仍使用发起时的参数快照。
- [ ] E11：正常导出完成后系统临时目录无残留 `scpr_*` 文件；异常路径临时文件也被清理。

### F 组：供应商导出及原有功能回归
- [ ] F01：供应商排行导出接口路径、6 列字段及顺序、工作表名、中文文件名、全部分页导出、P2 权限、临时文件清理均保持完全正常。
- [ ] F02：产品排行与供应商排行正常分页、顶部查询/重置、月份快捷筛选正常。
- [ ] F03：供应商模式下中间产品排行默认利润降序、独立排序查询/重置、切换供应商保留中间排序、右侧主要产品 8 种动态排序联动正常。
- [ ] F04：产品模式下点击左侧产品下钻中间供应商（销量降序）及右侧主要供应商列表正常。
- [ ] F05：未分类产品与未分类供应商展示及禁止下钻提示正常。
- [ ] F06：浏览器控制台无新增 JS 报错；`SupplyChainService.php`、数据库、权限表、第三方依赖均未改动。

---

## 二十五、已知风险及尚未验证事项

1. **并列排序次序**：与供应商排行一致，排序值相同时 `usort` 相对顺序可能存在偶发差异（业务已接受，本次不改共用排序算法）。
2. **真实性能数据尚未验证**：本阶段为只读分析，尚未在真实 CRM 业务库上运行产品排行全量导出，574 条及数千条产品的真实统计耗时、XLSX 构建耗时、文件大小与峰值内存需在第二阶段验收时通过服务端日志实测确认。
3. **真实浏览器与多账号权限矩阵尚未验证**：本阶段未修改代码且未在已登录浏览器环境执行端到端下载，需在第二阶段实施后由本地/测试环境完成 A~F 组实测。
4. **shutdown 清理注册时机细节**：现有代码在 `outputSupplierRankXlsxFile()` 内注册 shutdown 清理；第二阶段可顺手将 shutdown 注册前置至 `createSecureTempFilePath()` 之后，以覆盖 `Writer::save()` 阶段极端 Fatal Error 兜底。

---

## 二十六、是否具备进入第二阶段的条件

**具备。**

依据如下：
1. 后端 `SupplyChainService::getProductRank()` 与 `sortAndPaginate()` 已完整支持 `limit=0` 全量查询，无需修改 Service 与数据库。
2. 现有供应商排行导出的 P2 权限、PhpSpreadsheet 1.29.11、P1/P2 安全输出与四重临时文件清理机制、前端 `fetch + Blob` 与状态保护机制均已在线上验证稳定，复用路径清晰。
3. 最小修改范围严格收敛在 `SupplyChain.php` 与 `index.html` 两个业务文件内，无技术阻塞，无第三方依赖新增，对现有供应商导出及供应链分析核心功能回归风险极低。

> **第一阶段只读分析已完成，现已停止执行，等待审核本报告并下达第二阶段实施指令。**
