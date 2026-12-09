# 内贸CRM——供应商排行中间产品独立排序功能分析报告

> **阶段**：第一阶段（只读分析）  
> **日期**：2026-04-09  
> **结论先行**：可仅改 `application/admin/view/supply_chain/index.html` 完成需求；后端 `getSupplierProducts` 已支持 `sort_field` / `sort_order`；**具备进入第二阶段的条件**。  
> **本阶段未修改任何业务代码、数据库或后端文件。**

---

## 1. 需求理解及业务规则

### 1.1 目标

在「供应链管理 → 供应链分析 → **供应商排行**」模式下，为中间「产品排行」增加**独立排序工具栏**，使其与顶部左侧供应商排行排序条件解耦。

### 1.2 核心业务规则（摘要）

| 规则 | 说明 |
|---|---|
| 范围 | 仅供应商排行模式；产品排行模式不显示、不改行为 |
| 默认 | 左栏仍销量降序；中栏首次为**利润降序** |
| 独立性 | 顶部 `sortField/sortOrder` 与中间生效排序互不覆盖 |
| 草稿/生效 | 仅改中间下拉不立即请求；点「查询」后生效；切换左栏供应商保留已生效中间排序 |
| 重置 | 中间重置 → 利润降序并自动重载；顶部重置 → 额外恢复中间利润降序 |
| 统计口径 | 禁止改审核、时间、分组、利润分摊等计算逻辑；排序只用后端已有 `profit` 字段 |
| 右侧联动 | 「主要产品」应按中间已生效排序字段/方向调整标题与展示值（本阶段仅评估） |

---

## 2. 相关文件的真实路径

经项目检索，路径与提示词一致，无偏移：

| 角色 | 真实路径 |
|---|---|
| 前端页面（预计唯一改动点） | `application/admin/view/supply_chain/index.html` |
| 控制器 | `application/admin/controller/SupplyChain.php` |
| 服务层 | `application/admin/service/SupplyChainService.php` |

相关接口：

| 用途 | 方法 | URL 常量（页面内） |
|---|---|---|
| 左栏-产品排行 | `getProductRankData` | `API.productRank` |
| 左栏-供应商排行 | `getSupplierRankData` | `API.supplierRank` |
| 中栏-产品下的供应商 | `getProductSupplierDetailData` | `API.productSupplierDetail` |
| 中栏-供应商下的产品 | `getSupplierProducts` | `API.supplierProducts` |

---

## 3. 当前页面结构及双模式工作原理

### 3.1 布局

`#scWorkbench` 全屏工作台：

1. 顶栏：标题 + 模式切换（`data-mode="product|supplier"`）
2. 筛选栏：时间 / 关键字 / **顶部排序** / 查询 / 重置 / 月份快捷
3. 汇总卡片：`#scSummaryCards`
4. 三栏：左排行 / 中下钻 / 右详情

中栏 DOM 当前为：

```211:218:application/admin/view/supply_chain/index.html
        <div class="sc-col sc-col-mid">
            <div class="sc-col-header">
                <span class="sc-col-title" id="scMidTitle">供应商排行</span>
                <span class="sc-col-subtitle" id="scMidSubtitle"></span>
            </div>
            <div class="sc-col-body" id="scMidBody"></div>
            <div class="sc-col-summary" id="scMidSummary"></div>
        </div>
```

中间排序工具栏适合插在 `.sc-col-header` 与 `#scMidBody` 之间。

### 3.2 双模式

| 模式 | `state.mode` | 左栏 | 中栏 | 右栏 |
|---|---|---|---|---|
| 产品排行 | `product` | 产品排行 | 该产品的供应商明细 | 当前产品详情 |
| 供应商排行 | `supplier` | 供应商排行 | 该供应商的产品明细 | 当前供应商详情 |

切换入口：`switchMode(mode)`（约 882–905 行）。切换时会：清空关键字、顶部排序恢复 `qty/desc`、`clearSelection()`、重载左栏并 `autoSelectFirstValidRow()`。

---

## 4. 左侧供应商排行完整执行链路

以供应商模式为例：

```
用户点顶部查询 applyQuery()
  → 写入 state.timebucket/at_time/month_keys/keyword/sortField/sortOrder
  → loadLeftRank()
       → buildLeftQueryParams()  // 使用 state.sortField / state.sortOrder
       → POST SupplyChain/getSupplierRankData
       → SupplyChain::collectCommonParams()
       → SupplyChainService::getSupplierRank()
       → sortAndPaginate()
  → autoSelectFirstValidRow() → selectLeftRow() → loadMidDrillDown()
```

关键参数构建（已核实）：

```451:458:application/admin/view/supply_chain/index.html
    function buildLeftQueryParams() {
        return $.extend({}, buildTimeParams(), {
            keyword: state.keyword || '',
            sort_field: state.sortField || 'qty',
            sort_order: state.sortOrder || 'desc',
            page: state.page || 1,
            limit: LEFT_LIMIT
        });
    }
```

左栏默认排序：`state.sortField = 'qty'`，`state.sortOrder = 'desc'`（state 初始化 284–301 行）。

---

## 5. 中间产品排行完整执行链路

```
selectLeftRow(supplierId, row)
  → loadMidDrillDown()
       → URL = API.supplierProducts（供应商模式）
       → field = 'supplier_id'
       → data = buildDrillDownParams(field, state.selectedId)
       → POST SupplyChain/getSupplierProducts
       → collectCommonParams()
       → getProductBreakdownBySupplier($supplierId, $params)
       → aggregateRowsByProductName() + sortAndPaginate()
  → 成功后 renderMidPane() + renderRightPane()
```

控制器（已核实）：

```172:183:application/admin/controller/SupplyChain.php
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
```

`collectCommonParams()` 已接收 `sort_field` / `sort_order`（218–219 行）。

---

## 6. 当前中间排行固定销量降序的根本原因

**根因在前端参数硬编码，不在后端默认值单独决定行为。**

```461:469:application/admin/view/supply_chain/index.html
    function buildDrillDownParams(field, value) {
        var params = $.extend({}, buildTimeParams(), {
            sort_field: 'qty',
            sort_order: 'desc',
            page: 1,
            limit: 0
        });
        params[field] = value;
        return params;
    }
```

要点：

1. `buildDrillDownParams` **写死** `sort_field: 'qty'`、`sort_order: 'desc'`。
2. 该函数被 **两种模式共用**（产品模式下钻供应商、供应商模式下钻产品均走 `loadMidDrillDown` → `buildDrillDownParams`）。
3. 顶部 `state.sortField/sortOrder` **从未传入**中栏请求。
4. 后端 `DEFAULT_SORT_FIELD = 'qty'` 仅在参数缺失/非法时降级；当前前端始终显式传 `qty`，故表现稳定为销量降序。

**因此：不能全局把该硬编码改为 `profit`，否则产品排行模式的中栏供应商列表也会变成利润排序，违反需求 9。**

---

## 7. 后端现有排序能力及参数白名单验证

### 7.1 白名单

```68:72:application/admin/service/SupplyChainService.php
    /** 允许的排序字段白名单，防止排序字段被外部任意传入 */
    const SORT_FIELD_WHITELIST = ['qty', 'total_price', 'purchase_price', 'profit', 'product_count'];

    /** 排序字段缺省/降级时使用的默认字段 */
    const DEFAULT_SORT_FIELD = 'qty';
```

需求四字段均在白名单内：`profit` / `qty` / `total_price` / `purchase_price`。  
`product_count` 仅供应商排行左栏有意义；供应商→产品明细行无该字段，若误传会降级为 `qty`（824–826 行），不影响本次中栏选项设计。

### 7.2 排序实现（数值比较）

```818:833:application/admin/service/SupplyChainService.php
    private function sortAndPaginate(array $list, array $params): array
    {
        $sortField = in_array($params['sort_field'] ?? '', self::SORT_FIELD_WHITELIST, true)
            ? $params['sort_field']
            : self::DEFAULT_SORT_FIELD;
        // ...
        $sortOrder = strtolower((string)($params['sort_order'] ?? 'desc')) === 'asc' ? 'asc' : 'desc';

        usort($list, function ($a, $b) use ($sortField, $sortOrder) {
            $result = ($a[$sortField] ?? 0) <=> ($b[$sortField] ?? 0);
            return $sortOrder === 'asc' ? $result : -$result;
        });
```

`aggregateRowsByProductName()` 将 `qty/total_price/purchase_price/profit` 按浮点累加并 `round`，返回数值型字段。`<=>` 做数值比较，**不存在按数字字符串字典序排序的问题**。

负利润、零利润均可正常比较；相同值时 `usort` 相对顺序不稳定，与现网其它排行一致，无需为本需求改后端。

### 7.3 结论

**可以直接复用** `SupplyChain/getSupplierProducts` + 现有 `sort_field` / `sort_order`，**无需改 Controller / Service / 数据库**。

---

## 8. 独立排序状态变量设计方案

建议在 `state` 中新增（命名贴合现有 camelCase）：

```javascript
// 中间产品排行——已生效（真正发请求用）
midSortField: 'profit',
midSortOrder: 'desc',

// 中间产品排行——UI 草稿（仅下拉展示；点查询前不触发重载）
midSortFieldDraft: 'profit',
midSortOrderDraft: 'desc'
```

可选常量：

```javascript
var MID_SORT_FIELDS = [
    {value: 'profit', label: '利润'},
    {value: 'qty', label: '销量'},
    {value: 'total_price', label: '销售额'},
    {value: 'purchase_price', label: '采购成本'}
];
var MID_DEFAULT_SORT_FIELD = 'profit';
var MID_DEFAULT_SORT_ORDER = 'desc';
```

### 8.1 与顶部状态隔离

| 状态 | 用途 | 默认 |
|---|---|---|
| `state.sortField` / `sortOrder` | 仅左栏 `buildLeftQueryParams` | `qty` / `desc` |
| `state.midSortField` / `midSortOrder` | 仅供应商模式中栏请求 | `profit` / `desc` |
| `*Draft` | 中间下拉当前显示值 | 同生效值，可不同步到请求 |

### 8.2 参数构建改造原则

`buildDrillDownParams` 必须按模式分支：

```javascript
function buildDrillDownParams(field, value) {
    var sortField = 'qty';
    var sortOrder = 'desc';
    if (!isProductMode()) {
        sortField = state.midSortField || MID_DEFAULT_SORT_FIELD;
        sortOrder = state.midSortOrder || MID_DEFAULT_SORT_ORDER;
    }
    // ...
}
```

**禁止**把顶部 `state.sortField` 直接塞进中栏；**禁止**无条件改成 `profit`。

### 8.3 会话内跨模式保留

`switchMode` **不要清空** `midSortField/midSortOrder`（及 Draft）。  
切回供应商模式时继续用会话内已生效中间排序；整页刷新后由 state 初始化回到利润降序。  
产品模式隐藏工具栏即可，其请求仍走硬编码式的 `qty/desc` 分支。

---

## 9. HTML 新增区域及 CSS 样式设计

### 9.1 HTML（建议）

在中栏 header 与 body 之间增加：

```html
<div class="sc-mid-sort-bar" id="scMidSortBar" style="display:none;">
    <label>排序：</label>
    <select id="scMidSortField" class="form-select form-select-sm"></select>
    <select id="scMidSortOrder" class="form-select form-select-sm">
        <option value="desc" selected>降序</option>
        <option value="asc">升序</option>
    </select>
    <button type="button" class="btn btn-primary btn-sm" id="scMidQueryBtn">
        <i class="bi bi-search"></i> 查询
    </button>
    <button type="button" class="btn btn-secondary btn-sm" id="scMidResetBtn">
        <i class="bi bi-arrow-counterclockwise"></i> 重置
    </button>
</div>
```

显示控制：`syncMidSortBarVisibility()` —— 仅 `state.mode === 'supplier'` 时 `display:flex`，否则 `none`。  
在 `init`、`switchMode` 中调用。

### 9.2 CSS（局部，复用 Bootstrap）

```css
.sc-mid-sort-bar {
    flex-shrink: 0;
    padding: 6px 12px;
    background: #fff;
    border-bottom: 1px solid #e9ecef;
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px;
}
.sc-mid-sort-bar label { margin: 0; white-space: nowrap; color: #555; font-size: 12px; }
.sc-mid-sort-bar .form-select { font-size: 12px; width: auto; min-width: 96px; }
```

注意：中栏宽度约 34%，工具栏需 `flex-wrap` + 紧凑字号，避免撑出横向滚动；**不要**占用 `#scMidSubtitle`（当前供应商名）区域。

查询/重置按钮类名与顶部 `#scQueryBtn` / `#scResetBtn` 一致：`btn-primary` / `btn-secondary` + `btn-sm`。

---

## 10. 中间查询和重置按钮的实现方案

### 10.1 中间查询 `applyMidQuery()`

1. 从 `#scMidSortField` / `#scMidSortOrder` 读草稿值写入 `midSortField` / `midSortOrder`（同时回写 Draft）。
2. 校验当前 `state.selectedId` 非空且非未分类；否则提示或保持空态，**不发请求**。
3. **仅**调用 `loadMidDrillDown()`。
4. **禁止**：`loadLeftRank`、改顶部排序/时间/关键字、改选中供应商、改顶部汇总。

时间条件继续用 `buildTimeParams()` → **已生效**的 `state.timebucket/at_time/month_keys`（即使用户改了顶部时间但未点顶部查询，中间查询也不读未生效 UI）。

### 10.2 中间重置 `resetMidSort()`

1. Draft + 生效均设为 `profit` / `desc`。
2. 同步下拉显示。
3. 若有有效选中供应商，自动 `loadMidDrillDown()`（无需再点查询）。
4. 不触碰顶部筛选与左栏。

---

## 11. 顶部查询、顶部重置、切换供应商的联动方案

| 用户操作 | 左栏 | 中栏排序状态 | 中栏数据 |
|---|---|---|---|
| 首次进入供应商排行 | 销量降序 | 利润降序（初始化） | 随首个有效供应商加载 |
| 顶部查询 `applyQuery` | 用顶部排序重载 | **保留**已生效中间排序 | `autoSelectFirstValidRow` → `loadMidDrillDown` 用中间生效排序 |
| 中间查询 | 不变 | 更新为新条件 | 仅重载中+右 |
| 中间重置 | 不变 | 恢复利润降序 | 自动重载中+右 |
| 点击左栏其他供应商 `selectLeftRow` | 仅换选中 | **不重置**中间排序 | 用已生效中间排序拉新产品 |
| 顶部改时间/关键字并查询 | 更新 | 保留中间排序 | 新时间下按中间排序重载 |
| 顶部重置 `resetFilters` | 恢复顶部默认 | **额外恢复**中间利润降序 + 同步下拉 | 随左栏重载+自动选中一次中栏请求即可 |

### 11.1 顶部重置避免重复 Ajax

`resetFilters` 现逻辑：`loadLeftRank().then(autoSelectFirstValidRow)` → 内部一次 `loadMidDrillDown`。  

实施方案：在调用 `loadLeftRank` **之前**把中间生效/草稿/下拉统一重置为利润降序，**不要**再单独先发一次中栏请求。这样仍只有「左 1 次 + 中 1 次」，无额外重复。

### 11.2 切换供应商为何不会丢排序

`selectLeftRow` 只清 `midList/midSummary` 并 `loadMidDrillDown`，**不碰**顶部排序，也不会（在按方案改造后）重置 `midSort*`。只要 `buildDrillDownParams` 读生效中间排序即可满足「连续点多个供应商仍按采购成本降序」等规则。

---

## 12. 两种排行模式的状态隔离方案

| 检查点 | 现状 | 第二阶段做法 |
|---|---|---|
| 工具栏可见性 | 无 | 仅 supplier 显示 |
| `buildDrillDownParams` | 双模式均 qty/desc | product 仍 qty/desc；supplier 用 midSort* |
| `switchMode` | 重置顶部排序、清选中 | **不**清空 midSort*；切换后 `syncMidSortBarVisibility` |
| `renderRightPane` 主要列表 | 双模式均显示 qty | 产品模式保持「主要供应商 + qty」；供应商模式按 midSort* 联动 |
| 初始化 `init` | 默认 product 模式 | 隐藏中栏工具栏；进入 supplier 后再显示 |

风险控制：所有对中栏排序的读写都加 `!isProductMode()` 守卫，避免污染产品模式。

---

## 13. 右侧主要产品联动分析

### 13.1 现状（已核实）

```800:808:application/admin/view/supply_chain/index.html
        html += '<div class="sc-detail-sub-title">' + (isProductMode() ? '主要供应商' : '主要产品') + '</div>';
        if (state.midList.length) {
            html += '<ul class="sc-top-list">';
            $.each(state.midList.slice(0, 3), function (i, item) {
                var itemName = isProductMode() ? (item.supplier_name || '') : (item.product_name || '');
                html += '<li><span class="sc-top-rank">' + (i + 1) + '</span>'
                    + '<span class="sc-top-name">' + escapeHtml(itemName) + '</span>'
                    + '<span class="sc-top-qty">' + formatQty(item.qty || 0) + '</span></li>';
            });
```

问题：中栏改为利润排序后，`slice(0,3)` 是利润前三，但数值仍显示销量 → **排名依据与展示值不一致**。

### 13.2 可行性

| 项 | 评估 |
|---|---|
| 数据来源 | 复用 `state.midList`，无需新接口 |
| 标题映射 | 按 `midSortField` + `midSortOrder` 生成文案（需求表 8 组） |
| 数值格式 | 金额字段用 `formatMoney`（可加 `￥`）；销量用 `formatQty` |
| 不足 3 条 | 现有 `slice(0,3)` 已满足 |
| 其它摘要字段 | 仍用 `midSummary` / 左栏行，统计口径不变 |
| 产品模式 | 继续「主要供应商」+ 销量，不动 |

### 13.3 建议

**第二阶段应同步调整**供应商模式下的右侧「主要产品」标题与数值；否则交付体验存在明显口径错位。改动仍局限在 `renderRightPane()`（及可选小工具函数），不增加 Ajax。

CSS 类名 `.sc-top-qty` 可继续复用，仅改内容；非必须改类名。

---

## 14. Ajax 并发请求及旧请求覆盖风险分析

### 14.1 现有防护

```301:301:application/admin/view/supply_chain/index.html
        requestSeq: {left: 0, mid: 0}  // 防止旧请求覆盖新请求的渲染结果
```

- `loadLeftRank` / `loadMidDrillDown`：发起前 `++seq`，回调比对不一致则丢弃。
- `clearSelection`：`state.requestSeq.mid++`，使进行中的中栏请求全部失效。

### 14.2 场景评估

| # | 场景 | 现有行为 | 是否够用 | 建议 |
|---|---|---|---|---|
| 1 | 快速点不同供应商 | 每次 `loadMidDrillDown` 递增 mid seq | 够用 | 保持 |
| 2 | 快速点中间查询 | 同上 | 够用 | 保持 |
| 3 | 查询后立即重置 | 两次 mid 请求，后者胜出 | 够用 | 保持 |
| 4 | 中栏未完成切供应商 | 新 mid seq 丢弃旧响应 | 够用 | 保持 |
| 5 | 中栏未完成切模式 | `clearSelection` 作废 mid | 够用 | 保持 |
| 6 | 中栏未完成顶部查询 | `autoSelectFirstValidRow`→`clearSelection` 作废旧 mid | 够用 | 保持 |
| 7 | 中栏未完成顶部重置 | 同 6 | 够用 | 保持 |
| 8 | 无有效选中 | `loadMidDrillDown` 开头 `if (!state.selectedId) return` | 够用 | 中间查询同样先校验 |
| 9 | 未分类供应商 | `selectLeftRow` 本地提示，不请求 | 够用 | 中间查询遇未分类应直接 return |
| 10 | 无产品数据 | 空态文案 | 够用 | 保持 |
| 11 | 超时/失败 | `renderErrorState` + `renderRightPane` | 够用 | 保持 |
| 12–13 | 零/负/相同利润 | 后端数值排序 | 够用 | 无需改 |
| 14 | 数字字符串排序 | 聚合后为 float | 无风险 | — |

### 14.3 已知残留体验问题（非本需求引入）

切换左栏有效行时：中栏立刻 `renderLoading`，但**右栏仍短暂显示上一供应商详情**，直到新 mid 响应返回。  
`requestSeq` 保证最终不会「中栏 A、右栏 B」，但加载过程中可能「中栏 loading(B)、右栏仍 A」。

**最小补强（可选，第二阶段决定）**：在 `selectLeftRow` 发起 mid 请求前，对右栏做 loading/占位或先按新 `selectedRow` 渲染摘要骨架（主要产品区可暂空）。非必须，但可降低错位感。

中间独立排序本身不新增 left 请求，**不会放大** left/mid 交叉覆盖风险。

---

## 15. 空数据、未分类供应商及接口异常处理方案

| 情况 | 方案 |
|---|---|
| 未选供应商 | 中间查询/重置：不请求；保持「请选择左侧供应商」 |
| 未分类供应商 | 前端不发 `getSupplierProducts`；控制器亦拒空 `supplier_id` |
| 中栏空列表 | 现有「当前供应商暂无产品统计数据」；右栏主要产品空态 |
| 接口失败/超时 | 现有 error 态 + layer.msg；`requestSeq` 防覆盖 |
| 左栏无数据 | 现有空态；不自动下钻 |

---

## 16. 预计修改文件清单及具体函数位置

### 16.1 计划修改（仅 1 个文件）

**`application/admin/view/supply_chain/index.html`**

| 区域 | 位置/函数 | 改动要点 |
|---|---|---|
| CSS | `<style>` | `.sc-mid-sort-bar` 等 |
| HTML | 中栏 col | `#scMidSortBar` 工具栏 |
| 常量 | `SORT_FIELDS` 附近 | `MID_SORT_FIELDS` / 默认常量 |
| state | 约 284 行 | `midSortField/Order` + Draft |
| 参数 | `buildDrillDownParams` | 按模式注入中间排序 |
| 新函数 | — | `syncMidSortBarVisibility` / `syncMidSortDraftToUI` / `applyMidQuery` / `resetMidSort` / `resetMidSortStateToDefault` / `getMidTopProductsMeta`（可选） |
| 右栏 | `renderRightPane` | 供应商模式标题+数值联动 |
| 选中 | `selectLeftRow` | 可选右栏加载态补强 |
| 模式 | `switchMode` | 显隐工具栏；不清 midSort |
| 顶部重置 | `resetFilters` | 先恢复中间默认排序再拉数 |
| 事件 | `bindEvents` | 绑定中栏查询/重置；下拉仅改 Draft |
| 初始化 | `init` | 填充中栏下拉；显隐工具栏 |

### 16.2 原则上不修改

- `application/admin/controller/SupplyChain.php`
- `application/admin/service/SupplyChainService.php`
- 数据库表结构/数据
- 公共 JS/CSS、其它业务模块

**本阶段分析未发现必须改后端的阻塞点。**

---

## 17. 第二阶段最小修改实施方案（待确认后执行）

1. **HTML/CSS**：插入中栏排序条与紧凑样式。  
2. **state + 常量**：中间生效/草稿排序，默认利润降序。  
3. **改造 `buildDrillDownParams`**：仅供应商模式使用 `midSort*`；产品模式维持 `qty/desc`。  
4. **实现 `applyMidQuery` / `resetMidSort`**，绑定按钮。  
5. **`resetFilters`**：重置中间排序状态与 UI，再走现有左栏重载链路（避免额外 mid 请求）。  
6. **`switchMode` / `init`**：工具栏显隐；会话内保留 midSort。  
7. **`renderRightPane`**：供应商模式按生效排序联动「主要产品」。  
8. **回归**：产品排行模式全链路冒烟，确认无行为变化。  
9. **不改** Service 默认排序常量、不改利润算法、不改库表。

---

## 18. 完整的本地测试及回归测试清单

### 18.1 供应商排行——独立排序

- [ ] 切入供应商排行：左栏销量降序；中栏利润降序；工具栏默认利润/降序  
- [ ] 仅改中间下拉不点查询：列表不变  
- [ ] 中间查询：仅中+右更新；左栏选中/排序/汇总不变  
- [ ] 中间重置：恢复利润降序并自动刷新；顶部条件不变  
- [ ] 中间设为采购成本降序并查询后，连续点多个供应商：均保持采购成本降序  
- [ ] 顶部改排序并查询：左栏变序；中间排序规则保留  
- [ ] 顶部改时间/关键字并查询：数据更新且中间排序保留  
- [ ] 顶部重置：顶部默认 + 中间利润降序；无多余重复请求感  
- [ ] 顶部改了时间但未点顶部查询，再点中间查询：仍用旧生效时间  

### 18.2 右侧联动

- [ ] 利润/销量/销售额/采购成本 × 升/降序：标题与数值类型正确  
- [ ] 不足 3 个产品只显示实际条数  
- [ ] 摘要其它字段（销量/金额/成本/利润/产品种类）与改前口径一致  

### 18.3 产品排行回归

- [ ] 无中间排序工具栏  
- [ ] 中栏供应商仍为销量降序  
- [ ] 右侧「主要供应商」仍显示销量  
- [ ] 模式来回切换：产品模式不被 midSort 污染；再回供应商模式保留会话内 midSort  

### 18.4 边界与并发

- [ ] 未分类供应商：不下钻；中间查询不发起无效请求  
- [ ] 无数据 / 超时 / 失败态  
- [ ] 快速连点供应商、中间查询、查询后立即重置、中栏进行中切模式/顶部查询  
- [ ] 负利润、零利润产品排序位置合理  
- [ ] 窄屏下中栏无异常横向滚动，不遮挡供应商名称字幕  

### 18.5 统计口径抽检

- [ ] 同一供应商、同一时间范围，改排序前后各产品 qty/金额/成本/profit **数值不变**，仅顺序变  
- [ ] 与改前对比：利润数值仍为 allocated 正式利润，非 sub_profit  

---

## 19. 风险等级及是否具备进入第二阶段的条件

| 维度 | 等级 | 说明 |
|---|---|---|
| 技术可行性 | 低风险 | 后端排序能力完备，前端硬编码是唯一根因 |
| 改动范围 | 低风险 | 单文件 `index.html` 即可 |
| 统计口径 | 低风险 | 不碰 Service 聚合与分摊 |
| 双模式隔离 | 中低风险 | 需严格按模式分支；测试清单可覆盖 |
| 右侧联动 | 中低风险 | 必须改文案/数值，否则体验不一致；仍无新接口 |
| Ajax 并发 | 低风险 | 现有 `requestSeq` 足够；可选右栏加载态补强 |
| 数据库 | 无 | 不需要 |

### 总评

**具备进入第二阶段的条件。**

建议第二阶段严格按「只改 `index.html`」实施；实施前需产品/负责人确认本报告（尤其右侧主要产品联动文案）后，再动代码。

---

## 附录 A：关键代码锚点速查

| 主题 | 文件 | 锚点 |
|---|---|---|
| 中栏硬编码 qty | `index.html` | `buildDrillDownParams` L461–469 |
| 左栏排序参数 | `index.html` | `buildLeftQueryParams` L451–458 |
| 中栏加载 | `index.html` | `loadMidDrillDown` L534–576 |
| 请求序号 | `index.html` | `requestSeq` L301；`clearSelection` L847–849 |
| 右侧前三 | `index.html` | `renderRightPane` L800–808 |
| 模式切换 | `index.html` | `switchMode` L882–905 |
| 顶部重置 | `index.html` | `resetFilters` L927–948 |
| 接口入口 | `SupplyChain.php` | `getSupplierProducts` L172–201 |
| 参数收集 | `SupplyChain.php` | `collectCommonParams` L211–222 |
| 产品拆分 | `SupplyChainService.php` | `getProductBreakdownBySupplier` L221–237 |
| 排序白名单 | `SupplyChainService.php` | `SORT_FIELD_WHITELIST` L69 |
| 排序执行 | `SupplyChainService.php` | `sortAndPaginate` L818–848 |

---

*报告结束。等待审核确认后进入第二阶段实施。*
