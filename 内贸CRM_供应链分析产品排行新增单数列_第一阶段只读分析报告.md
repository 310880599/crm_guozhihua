# 内贸 CRM 供应链分析产品排行新增「单数」列 —— 第一阶段只读分析报告

---

## 1. 需求与分析范围

### 1.1 业务需求（已经证实为本次唯一核心目标）

页面位置：供应链管理 → 供应链分析 → 产品排行。

当前左侧「产品排行」列表为五列：排名、产品名称、销量、销售额、利润。

目标六列顺序：排名、产品名称、**单数**、销量、销售额、利润。

| 字段 | 含义 |
|---|---|
| 单数 | 该产品涉及的实际成交业务订单数量。同一业务订单即使有多条相同产品明细，也只计 1。一张订单含不同产品时，可分别计入各产品单数。 |
| 销量 | 该产品实际成交的产品数量，沿用现有供应链分析口径。 |

禁止把订单明细行数、产品数量合计、供应商数量或发货次数当作单数。

### 1.2 本阶段边界

本阶段只做只读分析并落盘本报告。未修改业务代码、配置、数据库结构和业务数据；未执行 Git 提交/推送/部署；未调用会写库、导出、改缓存的业务接口。

数据库核验使用只读事务（`SET SESSION TRANSACTION READ ONLY` + `START TRANSACTION READ ONLY`），报告中不记录连接密码、客户联系方式等敏感信息。

### 1.3 结论分级约定

- **已经证实**：有当前源码路径/方法/行号，或本阶段只读 SQL 结果支撑。
- **方案建议**：第二阶段可执行的最小改法，尚未改代码。
- **尚未验证**：本阶段缺少样本、未登录页面或未跑写操作接口，不能当作已通过。

---

## 2. 工作区、项目身份、Git 基线与已有改动

| 核验项 | 实际结果 | 分级 |
|---|---|---|
| 当前工作区完整路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` | 已经证实 |
| 项目身份 | 河南豫工机械**内贸版 CRM**。依据：`config/database.php` 库名 `crmneimao`；Git 提交说明含「内贸CRM」；历史实施报告写明内贸版。远程 `github` 为 `yugong-crm-guonei.git`。 | 已经证实 |
| 框架与本地库 | ThinkPHP 5.1；PHP 7.4.3；MySQL 5.7.26；库 `crmneimao` | 已经证实 |
| Git 分支 | `master`，跟踪 `github3/master`，`up to date` | 已经证实 |
| HEAD | `dd744d8b34c42789446f9d52a89b9a926b77ad50` | 已经证实 |
| 最近提交说明 | `内贸CRM全站统计改造：修复控制面板ThinkPHP模板编译语法错误，本地页面验证通过` | 已经证实 |
| 分析开始时工作区 | `nothing to commit, working tree clean`，无未跟踪文件 | 已经证实 |
| `AGENTS.md` | 工作区及上级 `guoneizuixinone` 均未找到该文件 | 已经证实 |
| 项目约定 | 仅发现 `.cursor/rules/tp-layered-architecture.mdc`：业务代码在 `application/`，调用方向 Controller → Service → Model | 已经证实 |

本阶段唯一允许新增的文件是本报告。写入后工作区会出现这一份未跟踪 Markdown，不属于业务改动。

---

## 3. 当前页面及后端调用链

### 3.1 菜单与页面入口

| 环节 | 实际位置 | 分级 |
|---|---|---|
| 菜单 | 只读查询 `auth_rule`：`id=370 href=SupplyChain title=供应链管理`；`id=371 href=SupplyChain/index title=供应链分析 pid=370` | 已经证实 |
| 页面方法 | `application/admin/controller/SupplyChain.php` `index()` 第 39–42 行，`return $this->fetch()` | 已经证实 |
| 实际模板 | `application/admin/view/supply_chain/index.html`（当前 `supply_chain` 目录仅此一个模板） | 已经证实 |
| 旁路页面方法 | 同文件 `productRank()` 第 47–50 行也会 `fetch()`，但**不存在** `supply_chain/product_rank.html`。当前菜单走 `index`，本需求不依赖 `productRank()`。 | 已经证实（范围外记录） |

前端模式切换：`index.html` 第 195 行 `data-mode="product"` 为默认「产品排行」。此时左栏标题为「产品排行」（第 870 行）。

### 3.2 左侧产品排行数据接口

完整链路（已经证实）：

1. 前端 `loadLeftRank()`：`index.html` 第 739–754 行，产品模式请求 `API.productRank`。
2. URL 定义：第 320 行 `{:url("SupplyChain/getProductRankData")}`，POST JSON。
3. Controller：`SupplyChain::getProductRankData()` 第 75–100 行。收集参数后调用 `SupplyChainService::getProductRank()`，返回：
   - `data` = `$result['list']`
   - `count` = `$result['total']`
   - `summary` = `$result['summary']`
4. Service：`SupplyChainService::getProductRank()` 第 84–112 行。
5. 取数：`fetchAllocatedRows()` 第 444–447 行 → `fetchRows()` 第 464–497 行 → `allocateProfitToRows()` 第 509–550 行。
6. 聚合：`aggregateRowsByProductName()` 第 795–825 行。
7. 排序分页：`sortAndPaginate()` 第 1014–1044 行。
8. 前端渲染：`renderLeftPane()` 第 869–910 行。

当前接口**没有** `order_count` / `单数` 字段。列表行现有字段为：`product_name`、`qty`、`total_price`、`purchase_price`、`profit`（聚合结果，左表不展示采购成本）。

### 3.3 查询构造（不是 SQL GROUP BY）

`fetchRows()` 第 466–495 行（已经证实）：

```text
crm_order_item oi
INNER JOIN crm_client_order o ON oi.order_id = o.id
WHERE o.check_status = 2
  AND o.is_deleted = 0
  AND 时间条件作用于 o.order_time
  AND 可选 oi.product_name LIKE %keyword%
SELECT oi.id as item_id, oi.order_id, o.id as o_id, ...
ORDER BY o.order_time desc, o.id desc
```

聚合在 PHP 内存完成，数据库层不分页。因此新增单数必须在**完整筛选结果聚合阶段**计算，不能只统计当前页。

### 3.4 中间、右侧、顶部卡片是否复用同一查询

| 区域 | 数据来源 | 是否与左栏产品排行同一查询 | 分级 |
|---|---|---|---|
| 顶部统计卡片 | `loadLeftRank()` 成功后 `renderSummaryCards(res.summary)`，第 763、841–864 行。产品模式卡片为：产品数、销售数量、销售金额、采购成本、利润。 | 同一接口的 `summary`，**不是**当前页加总。`getProductRank()` 第 100–107 行在分页前用完整聚合列表计算 summary。 | 已经证实 |
| 中间栏（产品模式） | 选中左侧产品后 `loadMidDrillDown()` 第 791–810 行，请求 `getProductSupplierDetailData`，Service `getSupplierBreakdownByProductName()` 第 174–197 行 | **另一次** `fetchAllocatedRows()`，按 `TRIM(oi.product_name)=规范化名称` 过滤后再按供应商聚合 | 已经证实 |
| 右侧详情 | `renderRightPane()` 第 1035–1084 行，完全基于左栏选中行 + 中栏 summary，不再发请求 | 展示左栏行的销量/销售额/利润，以及中栏供应商数量 | 已经证实 |
| 供应商模式左栏 | `getSupplierRankData` / `getSupplierRank()` | 另一套接口 | 已经证实 |

核心需求只需改左侧产品排行展示。因 `aggregateRowsByProductName()` 同时被「供应商→产品下钻」`getProductBreakdownBySupplier()` 第 221–237 行使用，若把单数写入该方法，下钻接口会多返回一个字段，但供应商模式中栏当前不渲染该列。方案建议：可接受多返回字段；中栏与右侧本阶段不必展示单数。

`getProductRank()` 的 summary **当前不含单数合计**。本次需求未要求顶部卡片增加单数，方案建议保持卡片不变。

---

## 4. 涉及表、关联字段与产品分组依据

### 4.1 实际表与关联（以当前库为准，已经证实）

只读 `SHOW COLUMNS` / `information_schema` / `SHOW INDEX`：

| 表 | 作用 | 关键字段 |
|---|---|---|
| `crm_client_order` | 订单主表 | 主键 `id`；`order_no`；`check_status`（0 草稿、1 待审核、2 审核通过、3 审核不通过）；`is_deleted`（0 正常、1 已删除）；`order_time`；`profit`；`source`；`source_port`；`pr_user_id` |
| `crm_order_item` | 订单明细 | 主键 `id`；`order_id` = `crm_client_order.id`；`product_id` varchar；`product_name` 快照；`qty` int 可空；`total_price` / `purchase_price` / `sub_profit` 为 varchar |
| `crm_products` | 产品主档 | 有 `is_deleted`。**当前产品排行查询不 JOIN 此表** |

关联：

- `fetchRows()`：`INNER JOIN crm_client_order o ON oi.order_id = o.id`（第 466–467 行）。
- 库上存在外键 `fk_item_order`：`crm_order_item.order_id` → `crm_client_order.id`。
- 明细索引：`PRIMARY(id)`、`idx_order(order_id)`。
- 主表索引含 `PRIMARY(id)`、`idx_deleted_check_ordertime(is_deleted, check_status, order_time)`。

订单唯一标识建议使用 **`crm_client_order.id`**。只读核验：主表 200 行，`COUNT(DISTINCT id)=200`，`COUNT(DISTINCT order_no)=200`。`id` 是主键，比 `order_no` 更适合做去重键。`fetchRows()` 同时选出 `oi.order_id` 与 `o.id as o_id`，INNER JOIN 下二者相等。

### 4.2 产品分组依据（已经证实）

当前产品排行**不是按产品 ID 分组**。

- 类注释第 23–25 行、第 75 行、`aggregateRowsByProductName()` 第 788–799 行：分组键为 `normalizeProductName(oi.product_name)`，即 **trim 后的订单明细快照名称**，完全相同才合并。
- 不做 LIKE/包含/相似度合并。
- 不 JOIN `crm_products` 用主档名覆盖。历史改名按订单快照分别统计。
- 空名称归入「未分类产品」（第 27、803 行）。前端选中键也是产品名：`getLeftRowKey()` 第 462–468 行。
- 下钻使用 `TRIM(oi.product_name) = 规范化名称`（第 166、179 行），注释写明覆盖同名不同 `product_id`。

### 4.3 同名不同 ID、改名、空关联、历史产品

| 情况 | 当前库只读结果 | 对分组/单数的影响 |
|---|---|---|
| 同名不同 `product_id` | 有效订单中 `HAVING COUNT(DISTINCT product_id)>1` 结果为空 | 当前样本未出现；若出现，现口径会合并为一行，单数也应按名称合并后对订单去重 |
| 同一 `product_id` 不同快照名 | 已出现：`product_id=29` 对应「光伏板清洗机 / 111 / 22222」；`107` 对应「三维激光摊铺机 / 1111」；`160` 对应「全地形消防车 / 111」 | 现口径拆成多行。单数必须跟随该拆分，不能按 `product_id` 重组合并 |
| 空产品名 | 有效明细中空名称行数为 0 | 规则仍在；若出现应计入「未分类产品」的单数 |
| 空 `product_id` | 有效明细空 `product_id` 为 0 | 排行不依赖该字段 |
| 主档缺失 | 有效明细 `missing_product_master=0` | 当前无影响 |
| 主档已软删除 | 有效明细中关联 `crm_products.is_deleted=1` 的行 33 条，例如「三维激光摊铺机」21 行 | 因不 JOIN 主档，这些行**仍进入排行**。单数应同样计入，不能因主档删除而排除 |
| 名称首尾空格 | 有效明细 `padded_name_lines=0` | 现口径仍应先 trim 再分组、再去重订单 |

**方案建议**：新增单数与现有排行保持同一分组键 `trim(oi.product_name)`，不重新定义产品。上述主档改名拆行、软删除主档仍统计，属于现有口径，本阶段只记录，不重定义。

### 4.4 范围外数据现象（不顺手修改）

只读发现：`crm_order_item` 有 413 行，其中 **223 行** 的 `order_id` 在 `crm_client_order` 中不存在（`order_id` 范围约 569–807）。这些行因 INNER JOIN 不会进入产品排行。同时 `information_schema` 仍显示存在 `fk_item_order`。此为历史/导入遗留，不影响本次「在现有有效结果上计算单数」的方案，但说明不能把明细表全表行数当成成交数据。

另外，孤儿明细中存在「同一 `order_id` + 同一产品名多行」样本，例如孤儿 `order_id=633` 两行「手推扫雪机」、`743` 两行「加热毯」、`659` 两行「水泵」。这些订单头当前不存在，**不能当作有效排行样本**。

---

## 5. 现有统计、筛选、权限和排序口径

### 5.1 销量、销售额、利润

`aggregateRowsByProductName()` 第 811–814 行（已经证实）：

| 指标 | 计算 |
|---|---|
| 销量 `qty` | 组内明细 `SUM(IFNULL(oi.qty,0))`。`fetchRows()` 第 490 行已做 `IFNULL(oi.qty,0)`。不把 0/NULL 折算为 1。 |
| 销售额 `total_price` | 组内 `SUM(IFNULL(oi.total_price,0))`，再 `round(..., 2)` |
| 采购成本 `purchase_price` | 同样求和，左表不展示，顶部卡片展示 |
| 利润 `profit` | 不用 `SUM(oi.sub_profit)`。先把 `crm_client_order.profit` 按整单完整明细固定分摊到 `allocated_profit`（第 39–50、509–686、992–999 行），再按产品名加总 |

当前有效样本：有效明细 159 行，`SUM(qty)=159`，NULL/0/负数量均为 0。因此在**当前有效库**里，多数产品「单数」会碰巧等于「销量」，但这是样本特征（多数一行一件），**不能**把销量当单数。用户例子（20+15+13=销量 48、单数 3）在算法上必须按订单去重。

全站产品分析 `Products::getOrderProdDataWithMeta()`（约第 963–996 行）按 `COALESCE(明细快照名, 主档名)` 分组，且销量只加 `qty>0`。与供应链分析口径不同。本需求明确「沿用现有业务口径」，应以 `SupplyChainService` 为准，不向 Products 模块看齐。

### 5.2 筛选条件

Controller `collectCommonParams()` 第 642–654 行收集：

- `timebucket` / `at_time` / `month_keys`
- `keyword`
- `sort_field` / `sort_order`
- `page` / `limit`

时间：`applyTimeFilter()` 第 1051–1080 行，优先级 `month_keys > at_time > timebucket > 默认当月`，字段 `o.order_time`。

前端：

- 时间下拉第 202–209 行，默认 `month`。
- 自定义日期第 211–215 行。
- 关键字第 217–218 行，产品模式 placeholder「请输入产品名称」。
- 月份快捷第 230、292–309、513–518 行，拼当年 `YYYY-MM`。
- 查询/重置第 1447–1498 行。点查询才把 UI 写入 state 并重载左栏。
- 左栏分页 `LEFT_LIMIT=50`（第 360 行），请求带 `page/limit`（第 559–567 行）。

产品模式 keyword：`getProductRank()` 第 87–90 行，`oi.product_name LIKE %keyword%`，然后仍按规范化名称聚合。LIKE 是搜索不是合并。

本页**没有**询盘来源、运营端口、供应商、业务员等独立筛选项。这些字段存在于订单主表，但 `collectCommonParams()` 不接收，Service 也不按它们过滤。

### 5.3 排序与默认排序

后端白名单：`SORT_FIELD_WHITELIST = ['qty', 'total_price', 'purchase_price', 'profit', 'product_count']`（第 69 行）。默认 `DEFAULT_SORT_FIELD = 'qty'`（第 71 行）。`sortAndPaginate()` 第 1016–1024 行：非法字段回退 `qty`；若当前列表行没有该字段（例如产品排行没有 `product_count`），也回退 `qty`。方向仅 `asc` 为升序，否则降序。`usort` 只比较当前排序字段，**没有**第二排序键。

前端产品模式排序选项：`SORT_FIELDS.product` 第 335–340 行，销量为第一项。页面 state 默认 `sortField: 'qty', sortOrder: 'desc'`（第 371–372 行）。排序需点「查询」才生效。

### 5.4 权限与数据范围

| 层级 | 现状 | 分级 |
|---|---|---|
| 登录 | `Common::initialize()` 第 38–40 行，无 `session('aid')` 则跳转登录 | 已经证实 |
| 页面权限 | 非超管按 `auth_rule.href = 控制器/方法` 校验。菜单页为 `SupplyChain/index` | 已经证实 |
| Ajax 子接口 | 只读确认 `auth_rule` 仅有 `SupplyChain`、`SupplyChain/index`，没有 `getProductRankData` / `exportProductRank` 等节点。`Common.php` 第 64–67 行：找不到 `HrefId` 时不拦截。因此已登录用户即使没有页面菜单，理论上仍可能直接请求 Ajax。此为范围外既有问题，本阶段不修。 | 已经证实 |
| 导出 | `exportProductRank()` 第 222–227 行调用 `canExportSupplierRank()`，按是否拥有 `SupplyChain/index` 判断；超管 `admin_id=1` 放行 | 已经证实 |
| 行级数据范围 | `SupplyChainService` 查询**没有** `pr_user_id`、团队、运营端口、询盘来源过滤。能进入该模块的用户看到的是全公司有效订单统计 | 已经证实 |

单数必须继续走同一 `fetchRows()` 结果集，不得另开无状态过滤的订单计数查询，否则会放宽可见范围。当前模块本身无「仅本人订单」范围，单数也不应擅自加上或去掉范围。

---

## 6. 单数去重统计方案及其依据

### 6.1 正确口径（方案建议，依据已核实）

对当前筛选后的明细行，按现有产品分组键：

```text
单数(产品) = COUNT(DISTINCT 订单主键)
```

去重键：**`crm_client_order.id`**（实现上用已取出的 `oi.order_id` 或 `o.id`，INNER JOIN 后等价）。

必须同时满足：

1. 与销量相同的订单有效性：`o.check_status=2 AND o.is_deleted=0`。
2. 与销量相同的时间、keyword 筛选。
3. 同一订单同一产品多条明细只计 1。
4. 同一订单不同产品分别给各产品 +1。
5. 在完整筛选结果上计算，再排序分页。
6. 无成交时该产品不会出现在列表；若出现则单数至少为 1。前端对 0 值仍要显示 `0`。

### 6.2 为什么不能直接 `COUNT(*)`

`COUNT(*)` 计的是明细行数。当前**有效**排行样本中，按产品分组后 `COUNT(*) = COUNT(DISTINCT o.id)`，只读对比查询 `HAVING COUNT(*) <> COUNT(DISTINCT o.id)` 返回空。这只说明当前有效订单几乎「一单一品一行」，**不能**证明 `COUNT(*)` 永远正确。

孤儿明细已出现同单同名多行（633/743/659）。业务上也允许一单多行同产品。一旦有效订单出现这种情况，`COUNT(*)` 会把单数放大。

也不能用 `SUM(qty)`、供应商数、发货次数。

### 6.3 实现路径比较

当前架构是「先取出筛选后行级明细，再 PHP 分组」。`fetchRows()` 已选出 `oi.order_id`（第 488 行）。

**最小方案（推荐）**：在 `aggregateRowsByProductName()` 分组循环中，为每个产品名维护订单 ID 集合，最后写入整数 `order_count`（或同等字段）。不新增 SQL，不按产品逐条查订单，无 N+1。

伪代码级说明（第二阶段再写真实代码）：

```text
foreach row:
  key = trim(product_name)
  累加 qty / total_price / purchase_price / allocated_profit   // 保持现状
  orderIds[key][order_id] = true                               // 新增去重
foreach group:
  order_count = count(orderIds[key])
```

备选：另写 `GROUP BY TRIM(oi.product_name)` + `COUNT(DISTINCT o.id)` 的聚合 SQL。可行，但会与现有「PHP 聚合 + 利润分摊」双轨，还要保证 keyword、时间、状态过滤完全一致。不如在现有聚合点加去重集合。

不推荐：对每个产品再查一次订单数（N+1）；分页后再对当前页订单去重；用 `COUNT(DISTINCT product_id)`。

### 6.4 JOIN 是否会放大

当前 `INNER JOIN` 是明细到主表多对一，主表 `id` 为主键。只读核验：有效条件 join 后 `joined_rows=159` 且 `distinct_item_ids=159`，**没有**因 JOIN 复制明细。

因此在该 JOIN 上按行累加销量/销售额，再按 `order_id` 去重，不会额外放大。若第二阶段误 LEFT JOIN 发货表、供应商表或产品主档，才可能把行数放大；本方案不引入这些 JOIN。

### 6.5 字段命名建议

接口字段建议 `order_count`（整数），表头中文必须为「单数」。前端用 `formatQty(item.order_count || 0)` 或显式判空，保证 `0` 显示为 `0`，避免 `undefined`/`NaN`。

---

## 7. 审核状态与软删除适配现状

### 7.1 当前产品排行是否已落实有效订单口径

**已经证实：已落实。**

`fetchRows()` 第 469–470 行：

```php
$query->where('o.check_status', '=', 2)
    ->where('o.is_deleted', '=', 0);
```

表别名就是 `o` = `crm_client_order`，明细别名 `oi` = `crm_order_item`。

类注释第 15 行只写了 `check_status=2`，未写软删除，但代码已过滤 `is_deleted=0`。以代码为准。

利润分摊二次加载 `loadFullOrderItemsForAllocation()` 第 569–572 行只按已入选的 `order_id` 取整单明细，不再次放宽订单状态。这些 `order_id` 来自已过滤的有效订单。

### 7.2 明细表软删除

只读确认：`crm_order_item` **没有** `is_deleted` 或同类删除字段。明细随主表存在；主表软删除后，过滤 `o.is_deleted=0` 即可排除其明细。不存在「主表已删、明细仍被统计」的当前代码路径。

### 7.3 LEFT JOIN 后 WHERE 过滤关联表

当前是 **INNER JOIN** 主表，状态条件写在 WHERE。不存在「LEFT JOIN 明细/主档后再 WHERE 关联表字段，把主行意外变成内连接丢数」的问题。产品排行也不 JOIN `crm_products`，主档软删除不会丢历史快照行。

### 7.4 只读数据对照（已经证实）

主表状态分布：

| check_status | is_deleted | 订单数 |
|---|---|---|
| 0 草稿 | 0 | 17 |
| 1 待审核 | 0 | 11 |
| 2 审核通过 | 0 | 153 |
| 2 审核通过 | 1 | 1（`id=239`，明细产品「划线机」） |
| 3 审核不通过 | 0 | 18 |

有效明细 159 行，对应 153 张有效订单；有效订单无明细的数量为 0。

若错误地只过滤 `check_status=2` 而不过滤软删除：`id=239` 的「划线机」会被计入。只读对照：加 `is_deleted=0` 时该订单命中 0 行；只加 `check_status=2` 时命中 1 行。

若完全去掉状态过滤，「划线机」订单去重数从 48 升到 63。说明草稿/待审/失败/软删除订单确实会污染单数，必须沿用现有过滤。

**结论**：现有销量、销售额、利润已遵守 `check_status=2 AND is_deleted=0`。新增单数只要基于同一 `fetchRows()` 结果，就不会与旧指标口径分裂。本阶段不需要为对齐口径去改旧指标。

### 7.5 权限与单数

单数必须在现有筛选后的行集上计算。不得为算单数另查「全部订单」或「含未审核订单」。导出与列表共用 `getProductRank()`，单数会自然进入同一结果。

---

## 8. 前端六列布局影响

全部位于 `application/admin/view/supply_chain/index.html`。空状态/加载态使用整块 `div.sc-empty` / `div.sc-loading`（第 477–486、872–875 行），**没有**表格 `colspan`，无需改 colspan。

| 位置 | 现状 | 第二阶段需要 |
|---|---|---|
| 表头 | 第 881 行：排名、产品名称、销量、销售额、利润 | 在销量左插入「单数」 |
| 数据行 | 第 898–903 行：排名、名称、销量、销售额、利润 | 在销量左插入单数值 |
| 供应商模式表头/行 | 第 883、900 行，六列：排名、供应商名称、产品数、销量、销售额、利润 | **不要改**。`renderLeftPane()` 用 `isProductMode()` 分支，只改产品分支即可 |
| 列宽 | 左栏 `.sc-col-left { width: 36%; }` 第 96 行；表格 `width:100%`；数值列 `.sc-num` 右对齐第 144 行 | 六列后产品名可用宽度下降。供应商模式左栏已是六列，可参照。建议给「单数」加 `sc-num`，必要时略增左栏宽度或缩小 padding，避免利润列被裁切 |
| 对齐 | 排名、名称默认左对齐；销量等 `sc-num` 右对齐 | 单数应右对齐 |
| 空值 | `formatQty(item.qty \|\| 0)` | 单数同样兜底为 0 |
| 排名 | 第 878、893 行：`(page-1)*50 + i + 1` | 与列数无关，保持 |
| 选中行 | 点击 `tr.sc-row` 第 1528–1534 行 | 增列不改变 `data-key` |
| 响应式 | 工作台三栏固定比例，左栏内部 `overflow-y: auto`（第 134 行），表格未设横向滚动 | 窄屏下六列可能挤。方案建议至少保证利润列可见；是否加横向滚动由第二阶段页面验收决定 |
| 加载占位 | 左栏加载文案第 745 行 | 可不改 |

顶部卡片、中栏、右栏当前不展示单数。需求未要求它们增加单数。右栏「销售数量」继续表示销量。

未做浏览器实测（本阶段只读，且页面需登录）。六列是否完整显示列为**尚未验证**，需第二阶段登录后目视确认。

---

## 9. 排序、Excel 导出配套分析

本节与「左侧新增单数列」核心需求分开，供第二阶段决定是否纳入。

### 9.1 排序配套（当前不存在「单数」排序）

现状（已经证实）：

- 前端产品排序下拉无「单数」：第 335–340 行。
- 后端白名单无 `order_count`：第 69 行。
- 默认排序为销量降序，重置也回到销量降序：第 1427–1428、1474–1482 行。

若第二阶段要支持「单数升序/降序」，最小改动点：

1. `index.html` `SORT_FIELDS.product` 增加 `{value:'order_count', label:'单数'}`。
2. `SupplyChainService::SORT_FIELD_WHITELIST` 增加 `order_count`。
3. 聚合结果必须带该字段，否则 `sortAndPaginate()` 会因行内无字段而降级为销量排序（第 1020–1022 行）。
4. **不要**改 `DEFAULT_SORT_FIELD`，不要改页面默认 `qty desc`。

供应商模式白名单若加入 `order_count`，因供应商行没有该字段，会安全降级为销量排序。更稳妥的做法是仅当产品排行行包含该字段时允许按单数排序。

本需求原文未把「必须能按单数排序」列为硬性验收。列为配套项。

### 9.2 Excel 导出配套（当前存在产品排行导出，且为 5 列）

已经证实存在明确入口，且与本页左侧列表直接相关：

| 环节 | 位置 |
|---|---|
| 按钮 | 左栏「导出Excel」第 239–244 行，产品/供应商模式共用 `#scExportSupplierExcelBtn` |
| 前端 | `exportRankExcel()` 第 1363–1386 行；产品模式 URL `API.exportProductRank` 第 324 行 |
| 导出参数 | `buildRankExportParams()` 第 570–576 行：当前已生效时间/关键字/排序，不含分页 |
| Controller | `exportProductRank()` 第 215–347 行，内部再次调用 `getProductRank()`，强制 `page=1, limit=0` 导出全量 |
| 列定义 | `buildProductRankSpreadsheet()` 第 718–813 行，表头严格 5 列：排名、产品名称、销量、销售额、利润（第 729 行）；样式范围 `A1:E1`、自动筛选 `A1:E`、列宽 A–E |

因此：若列表增加单数而导出仍为 5 列，页面与 Excel 会不一致。配套建议（需第二阶段确认）：

- 导出列改为：排名、产品名称、**单数**、销量、销售额、利润。
- 同步修改表头、单元格列号（单数写入 C，销量改 D，销售额 E，利润 F）、数字格式、对齐、`AutoFilter`、列宽、注释中的「5 列」表述（第 210、718 行）。
- 数据继续来自 `getProductRank()` 全量列表，口径与列表一致。
- 供应商排行导出 `buildSupplierRankSpreadsheet()` 第 827 行起是另一套 6 列，**不要改**。
- 联合导出 `exportSupplierProductDetailRank()` 与产品排行左表无直接列对应关系，**不要改**。

导出属于写文件流接口，本阶段未实际导出，导出文件内容**尚未验证**。

### 9.3 中间供应商排行、右侧详情、顶部卡片

保持现有功能范围。仅当 `aggregateRowsByProductName()` 增加字段时，供应商下钻产品列表的 JSON 可能多一个未展示字段，不影响现表头。无需为单数改中栏/右栏/卡片，除非第二阶段另行要求。

---

## 10. 建议的最小修改文件清单

### 10.1 核心需求（左侧新增单数列并保证统计正确）

| 序号 | 文件 | 原因 |
|---|---|---|
| 1 | `application/admin/service/SupplyChainService.php` | 在现有产品名聚合中按订单主键去重，返回单数字段；保证完整筛选结果、状态/软删除/时间/keyword 口径不变。这是统计正确性的唯一后端落点。 |
| 2 | `application/admin/view/supply_chain/index.html` | 产品模式表头与数据行在销量左侧插入「单数」；处理 0 值、对齐和六列宽度。 |

Controller 列表接口 `getProductRankData()` 已原样返回 Service 的 `list`，核心展示**不必**改 Controller。

预计核心修改：**2 个文件**。

### 10.2 配套项（需第二阶段确认是否纳入）

| 序号 | 文件 | 原因 |
|---|---|---|
| 3 | `application/admin/controller/SupplyChain.php` | 仅当确认导出同步时，改 `exportProductRank()` 注释及 `buildProductRankSpreadsheet()` 的 5 列映射为 6 列。 |
| 4 | 仍为 `SupplyChainService.php` + `index.html` | 仅当确认增加「单数」排序时，扩展白名单与下拉选项，默认排序保持销量降序。 |

若核心 + 导出同步 + 排序都做，仍主要是上述 **3 个文件**（Service、Controller、View），不新增 Model。现有 `OrderItem` / `ClientOrder` Model 未被产品排行查询使用。

### 10.3 明确不改

- 供应商排行前后端列。
- 中栏、右栏、顶部卡片（除非另有指令）。
- `Products.php` / `DataStatistics.php` / `Operator.php` 的其他产品排行。
- 数据库。
- 权限节点（范围外问题只记录）。

---

## 11. 是否需要 DDL

**判断：优先不需要 DDL。** 依据：

1. 单数可由现有 `crm_order_item.order_id` + `crm_client_order.id` 去重计算，无需新字段落库。
2. 有效订单过滤字段 `check_status`、`is_deleted` 已存在，且当前查询已使用。
3. 明细已有 `idx_order(order_id)`，主档已有软删除+状态+时间组合索引。
4. 当前有效数据量小（有效订单 153、有效明细 159），现有「拉行 + PHP 聚合」可继续承载单数去重。

不能预先断言永远不需要索引。若后续数据量显著增大，可再评估 `(check_status, is_deleted, order_time)` 与现有 `idx_deleted_check_ordertime` 是否足够；那是性能优化，不是本功能的前置 DDL。本阶段只读 `EXPLAIN` 见第 12 节。

不建议为单数新增汇总表或触发器。

---

## 12. 查询性能、重复聚合风险和验证方案

### 12.1 性能

当前产品排行一次请求的主要成本：

1. `fetchRows()` 拉出筛选后全部明细。
2. `allocateProfitToRows()` 再按订单批量加载整单明细（每批 500，第 567–568 行），避免按行 N+1。
3. PHP 分组、排序、内存分页。

在聚合循环中增加订单 ID 集合，复杂度与现有行数线性相关，不增加 SQL 次数。禁止按产品循环查询 `COUNT(DISTINCT order_id)`。

只读 `EXPLAIN`（当月条件）：

- 现有明细拉取：先走 `o.idx_deleted_check_ordertime`，再 `oi.idx_order` 回表，当月估计 2 行。
- 对照用的 `GROUP BY TRIM(product_name) + COUNT(DISTINCT o.id)`：走同一组合索引，`Using temporary; Using filesort`。当前数据量可接受，但现架构并未使用这条 SQL。

### 12.2 重复累计风险

| 风险 | 现状 | 新增单数时 |
|---|---|---|
| JOIN 放大销量/销售额/利润 | 当前多对一 JOIN，有效样本 159=159，未放大 | 不要新增一对多 JOIN |
| `COUNT(*)` 当单数 | 当前有效样本碰巧等于去重订单数 | 必须 `DISTINCT` 订单主键 |
| 分页后统计 | 现 summary 在分页前计算 | 单数同样在分页前写入每行 |
| keyword 只命中部分明细 | 利润分摊仍按整单；销量只加命中行 | 单数应按命中行所属订单去重，与当前「该产品出现在结果中的订单」一致 |
| 共用 `aggregateRowsByProductName()` | 供应商下钻产品也会走该方法 | 多返回字段可接受；不要改变原销量/利润累加 |

### 12.3 验证方案与本阶段结果

本阶段未调用登录后的页面/导出接口，避免会话与导出副作用。下列「已经证实」均来自只读 SQL 或源码；与页面最终展示的一致性留待第二阶段。

| 编号 | 验证点 | 本阶段结果 | 分级 |
|---|---|---|---|
| V1 | 一单同产品仅一条明细 | 有效样本大量存在，如订单 `248/249/250` 均为单行「划线机」、qty=1。按去重口径单数贡献为 1 | SQL 已经证实；页面未验证 |
| V2 | 一单同产品多条明细，单数仍为 1 | **当前有效订单中不存在该样本**。孤儿明细有 633/743/659，但订单头不存在，不进入排行 | **尚未验证**（缺有效样本） |
| V3 | 同产品分布在多个订单 | 「划线机」有效订单去重 48、明细 48、销量 48。时间缩到 2026-12 时订单去重变为 2 | SQL 已经证实 |
| V4 | 一单多个不同产品 | 订单 `117` 五条不同产品；`143`、`242` 各两条不同产品。各产品应分别 +1，不能把整单只算给其中一个产品 | SQL 已经证实结构；页面未验证 |
| V5 | 草稿/待审/失败/软删除不计入 | 状态分布见第 7.4 节；软删 `id=239` 在 `is_deleted=0` 条件下为 0 行。源码已过滤 | 源码+SQL 已经证实；页面未验证 |
| V6 | 时间、搜索变化时单数同步 | 默认当月仅「划线机」2 单；全年「划线机」48 单；keyword「划线」只命中「划线机」且去重 48。Service 的 keyword/时间与列表明细同一查询 | SQL+源码已经证实过滤同源；页面未验证 |
| V7 | JOIN 不导致销量/销售额/利润额外重复 | 有效 join 行数 = 明细主键去重数 = 159 | SQL 已经证实 |
| V8 | 权限范围变化 | 本模块无行级权限过滤；未做多账号页面对比 | **尚未验证** |
| V9 | 浏览器六列布局、导出文件列 | 未登录页面、未执行导出 | **尚未验证** |

建议第二阶段只读复核 SQL（勿在报告外泄露客户信息）：

```sql
-- 有效口径下，按现有产品名分组同时给出单数与销量
SELECT TRIM(oi.product_name) AS pname,
       COUNT(DISTINCT o.id) AS order_count,
       COUNT(*) AS line_count,
       SUM(IFNULL(oi.qty,0)) AS qty_sum
FROM crm_order_item oi
INNER JOIN crm_client_order o ON oi.order_id = o.id
WHERE o.check_status = 2
  AND o.is_deleted = 0
  AND o.order_time >= '2026-12-01 00:00:00'
  AND o.order_time <= '2026-12-31 23:59:59'
GROUP BY TRIM(oi.product_name);

-- 寻找有效订单中「同单同产品多明细」样本；当前库预期为空
SELECT oi.order_id, TRIM(oi.product_name) AS pname, COUNT(*) AS line_cnt
FROM crm_order_item oi
INNER JOIN crm_client_order o ON oi.order_id = o.id
WHERE o.check_status = 2 AND o.is_deleted = 0
GROUP BY oi.order_id, TRIM(oi.product_name)
HAVING COUNT(*) > 1;
```

人工/页面步骤（第二阶段）：

1. 登录有供应链分析权限的账号，打开产品排行，默认本月，确认六列及「划线机」单数与上表一致。
2. 改时间到今年/自定义，确认单数随筛选变化。
3. 搜索产品名，确认列表与单数一起收缩。
4. 翻页后排名连续，单数仍是该产品全量筛选值，不是当前页订单数。
5. 抽订单 117，确认其中各产品在对应行的单数均包含该订单一次。
6. 确认软删订单 239 的「划线机」不增加单数。
7. 若纳入导出：导出当前筛选全量，核对列顺序与列表单数。
8. 用只读事务构造或等待真实「同单同产品两行」样本，确认单数不加 2。禁止为测试向生产库写入。

---

## 13. 已验证事项、未验证事项、待确认的业务歧义

### 13.1 已经证实

- 工作区、内贸身份、分支、HEAD、分析开始时干净树。
- 无 `AGENTS.md`；分层约定见 `.cursor/rules/tp-layered-architecture.mdc`。
- 页面真实入口是 `SupplyChain/index` + `supply_chain/index.html`，不是 `productRank()`。
- 左栏接口、Service 方法、INNER JOIN、PHP 按 trim 产品名聚合、内存分页。
- 销量/销售额按明细求和；利润按订单利润分摊。
- 查询已含 `o.check_status=2 AND o.is_deleted=0`。
- 明细表无软删除字段。
- 当前有效 JOIN 未复制行。
- 存在产品排行 Excel 导出，且当前为 5 列。
- 排序下拉目前没有单数；默认销量为降序。
- 本模块无按人/团队的行级数据范围。

### 13.2 尚未验证

- 登录后的浏览器列表、六列是否裁切、0 值展示。
- 页面接口返回是否与只读 SQL 单数完全一致（尚未调 `getProductRankData`）。
- Excel 实际文件。
- 有效订单「同单同产品多明细」——当前库无此有效样本。
- 多角色数据范围差异（当前实现本身无此过滤）。
- `productRank()` 独立页面因缺模板不可用（范围外）。

### 13.3 待确认的业务歧义（不自行裁定为已变更口径）

1. **产品定义**：现排行按快照名称，不按 `product_id`。同一主档改名会拆行。单数是否严格跟随该现状？本报告建议跟随，待第二阶段确认。
2. **qty=0 / NULL / 负数明细是否计入单数**：现销量会把 NULL 当 0 仍保留该行并参与分组。当前有效样本无此类数量。建议：只要该有效订单明细进入现排行，单数就计入该订单；不另设「销量必须>0 才计单」。
3. **无明细的有效订单**：当前有效订单无明细数为 0。现排行本就不统计无明细订单。单数同样不计。
4. **未分类产品是否展示单数**：建议展示，与其他指标同一行。
5. **顶部卡片 / 中栏 / 右栏是否也要单数**：需求只要求左侧列表。建议不加。
6. **是否必须增加单数排序、是否必须同步导出**：建议作为配套项由第二阶段确认。导出与列表长期不一致风险较高，建议同步。
7. **「实际成交」是否等于当前「审核通过且未删除」**：本任务已给出目标口径，且现排行已按此过滤。若业务还要求排除退货、部分发货等，当前表结构与本页均无此过滤，需另立需求。
8. **Ajax 无独立权限节点**：既有问题，单数需求不扩大该问题，但也不在本阶段修复。

---

## 14. 第二阶段建议实施步骤与验收标准

等待正式修改指令后再动手。建议顺序：

1. 再次确认工作区与 HEAD，避免覆盖他人改动。
2. 仅在 `SupplyChainService::aggregateRowsByProductName()`（或 `getProductRank()` 专用路径）按订单主键去重写入单数；默认排序、过滤、利润算法不变。
3. 改 `index.html` 产品模式左表为六列，单数在销量左侧，0 显示 0。
4. 按确认结果决定是否：扩展排序、同步 `buildProductRankSpreadsheet()` 为 6 列。
5. 只读 SQL 对照 + 登录页面验收 + 如纳入导出则核对 Excel。
6. 不改库、不改供应商排行列、不提交 Git，除非另有指令。

### 验收标准（核心）

1. 产品排行左表列顺序为：排名、产品名称、单数、销量、销售额、利润。
2. 单数为该产品在当前筛选下的去重订单数，去重键为订单主键。
3. 同单同产品多明细时单数不增加（需有效样本或第二阶段构造只读等价证明）。
4. 一单多产品时，各产品单数分别 +1。
5. 销量/销售额/利润与改前同一筛选结果保持一致（允许利润分位原有四舍五入）。
6. 草稿、待审核、审核失败、软删除订单不进入单数。
7. 时间、月份快捷、产品搜索变化后，单数与列表一起更新。
8. 单数为 0 时显示 0。
9. 默认排序仍为销量降序。
10. 中栏、右栏、顶部卡片、供应商排行保持原功能。
11. 不引入 N+1 逐产品计数。
12. 不新增数据库字段或表。

### 验收标准（配套，若纳入）

1. 排序可选单数升降序，非法参数仍回退销量。
2. 产品排行 Excel 为 6 列且含单数，全量、当前筛选、当前排序，与列表口径一致。

---

## 附录 A  关键源码索引

| 主题 | 文件 | 方法/位置 | 行号 |
|---|---|---|---|
| 页面入口 | `application/admin/controller/SupplyChain.php` | `index()` | 39–42 |
| 列表接口 | 同上 | `getProductRankData()` | 75–100 |
| 参数收集 | 同上 | `collectCommonParams()` | 642–654 |
| 产品排行导出 | 同上 | `exportProductRank()` | 215–347 |
| 导出列 | 同上 | `buildProductRankSpreadsheet()` | 718–813 |
| 排行主方法 | `application/admin/service/SupplyChainService.php` | `getProductRank()` | 84–112 |
| 行查询 | 同上 | `fetchRows()` | 464–497 |
| 状态过滤 | 同上 | `fetchRows()` | 469–470 |
| 产品名聚合 | 同上 | `aggregateRowsByProductName()` | 795–825 |
| 排序分页 | 同上 | `sortAndPaginate()` | 1014–1044 |
| 排序白名单 | 同上 | 常量 | 69–71 |
| 时间筛选 | 同上 | `applyTimeFilter()` | 1051–1080 |
| 前端接口 | `application/admin/view/supply_chain/index.html` | `API` | 319–327 |
| 前端排序选项 | 同上 | `SORT_FIELDS` | 334–348 |
| 左表渲染 | 同上 | `renderLeftPane()` | 869–910 |
| 导出按钮 | 同上 | 左栏 header / `exportRankExcel()` | 239–244、1363–1386 |

## 附录 B  本阶段未执行事项

- 未修改任何业务代码。
- 未执行导出、未写库、未改配置。
- 未做浏览器登录验收。
- 未生成除本报告外的新文件。
