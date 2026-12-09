# 内贸CRM——供应商排行中间产品独立排序功能最小修改实施报告

> **阶段**：第二阶段（最小修改实施）  
> **日期**：2026-04-09  
> **结论先行**：已仅修改 `application/admin/view/supply_chain/index.html` 完成全部正式需求；未改 PHP 后端与数据库；本地 Web 环境返回 502，浏览器联调未能完成，**具备交付用户本地浏览器验收的条件**（需用户侧环境可正常登录）。

---

## 1. 本次实施目标

在「供应链管理 → 供应链分析 → 供应商排行」中，为中间产品排行增加独立排序工具栏，实现：

1. 中间默认利润降序，与顶部左栏销量降序解耦  
2. 草稿/生效双状态；仅点中间查询才生效  
3. 切换供应商保留已生效中间排序  
4. 右侧主要产品标题与数值随中间已生效排序动态联动（八种组合）  
5. 产品排行模式行为不变  
6. 补强 Ajax 防覆盖与右侧加载态保护  

---

## 2. 实际修改文件清单

| 文件 | 操作 |
|---|---|
| `application/admin/view/supply_chain/index.html` | **唯一业务修改** |
| `内贸CRM_供应商排行中间产品独立排序功能最小修改实施报告.md` | 新增（本报告） |

**未修改**：Controller、Service、数据库、公共 JS/CSS、其它业务模块、配置与依赖。

---

## 3. 修改前后的核心代码差异

### 3.1 `buildDrillDownParams`（根因修复）

**修改前**：双模式硬编码 `qty/desc`。

**修改后**（按模式分支）：

```javascript
function buildDrillDownParams(field, value) {
    var sortField = 'qty';
    var sortOrder = 'desc';
    if (!isProductMode()) {
        sortField = normalizeMidSortField(state.midSortField);
        sortOrder = normalizeMidSortOrder(state.midSortOrder);
    }
    // ...
}
```

### 3.2 状态扩展

新增 `midSortField` / `midSortOrder`（已生效）与 `midSortFieldDraft` / `midSortOrderDraft`（草稿），默认均为 `profit` / `desc`。顶部 `sortField` / `sortOrder` 保持不变。

### 3.3 右侧 `renderRightPane`

供应商模式改用 `getMidTopProductsMeta()` 生成标题与数值字段；产品模式仍固定「主要供应商」+ 销量。

### 3.4 顶部查询/重置

`applyQuery` / `resetFilters` 在校验通过、发起左栏请求前调用 `clearSelection()` 提前作废旧中间请求；供应商模式顶部重置先调用 `resetMidSortStateToDefault()`（不发 Ajax）。

---

## 4. 新增 HTML 工具栏说明

插入位置：中栏 `.sc-col-header` 与 `#scMidBody` 之间。

| DOM ID | 用途 |
|---|---|
| `scMidSortBar` | 工具栏容器 |
| `scMidSortField` | 排序字段下拉 |
| `scMidSortOrder` | 排序方向下拉 |
| `scMidQueryBtn` | 中间查询 |
| `scMidResetBtn` | 中间重置 |

字段选项：利润 / 销量 / 销售额 / 采购成本；方向：降序 / 升序。  
查询/重置按钮分别复用 `btn-primary btn-sm` / `btn-secondary btn-sm`。

---

## 5. 新增局部 CSS 说明

新增 `.sc-mid-sort-bar`：

- `flex` + `flex-wrap`，紧凑字号与间距  
- 默认 `display: none`，供应商模式由 `syncMidSortBarVisibility()` 设为 `flex`  
- 不改变三栏宽度比例，不引入第三方 UI  

---

## 6. 中间草稿状态及生效状态说明

| 变量 | 含义 |
|---|---|
| `state.sortField` / `sortOrder` | 顶部左栏已生效排序 |
| `state.midSortField` / `midSortOrder` | 中间已生效排序（真正请求用） |
| `state.midSortFieldDraft` / `midSortOrderDraft` | 中间下拉草稿 |

规则：

- 仅改下拉 → 只更新 Draft，**不发请求**  
- 点中间查询 → Draft 写入生效值 → `loadMidDrillDown()`  
- 切换供应商 → **不重置**已生效中间排序  
- 未点查询时切换供应商 → 仍用上一次已生效排序  

校验：`normalizeMidSortField` / `normalizeMidSortOrder` + `MID_SORT_FIELDS` 白名单。

---

## 7. 中间默认利润降序实现原理

1. `MID_DEFAULT_SORT_FIELD = 'profit'`，`MID_DEFAULT_SORT_ORDER = 'desc'`  
2. `state` 初始化即写入上述默认值  
3. 供应商模式下 `buildDrillDownParams` 读取 `state.midSortField/Order`  
4. 继续调用既有 `SupplyChain/getSupplierProducts`，由后端 `sortAndPaginate` 排序  
5. 前端按接口返回顺序展示，不二次排序、不重算利润  

产品模式仍固定传 `qty/desc`，不受影响。

---

## 8. 中间查询及重置执行链路

### 查询 `applyMidQuery()`

```
供应商模式守卫
  → 读下拉并 normalize
  → 更新 Draft + 生效
  → syncMidSortDraftToUI
  → 无有效供应商则提示并 return
  → loadMidDrillDown()（仅一次中栏请求）
  → 成功后 renderMidPane + renderRightPane
```

禁止：`loadLeftRank`、改顶部筛选/排序/关键字、改选中供应商、改汇总卡片。

### 重置 `resetMidSort()` / `resetMidSortStateToDefault()`

- `resetMidSortStateToDefault()`：仅恢复状态与下拉为利润降序，**不发 Ajax**  
- `resetMidSort()`：调用上述方法后，有有效供应商则自动 `loadMidDrillDown()`  

---

## 9. 顶部查询、重置及供应商切换联动说明

| 操作 | 左栏 | 中间排序状态 | 中间数据 |
|---|---|---|---|
| 进入供应商排行 | 销量降序 | 利润降序（或会话内已生效值） | 随首个有效供应商加载 |
| 顶部查询 `applyQuery` | 用顶部排序重载 | **保留**中间已生效 | `clearSelection` 后自动选中再下钻 |
| 中间查询 | 不变 | 更新生效值 | 仅中+右 |
| 中间重置 | 不变 | 利润降序 | 自动重载中+右 |
| 切换供应商 `selectLeftRow` | 仅换选中 | **保留** | 用已生效中间排序 |
| 顶部重置 `resetFilters` | 恢复顶部默认 | **先** `resetMidSortStateToDefault` | 左 1 次 + 中 1 次（无额外 mid） |

`switchMode` **不清空** `midSort*`，会话内切回供应商模式保留此前生效排序；整页刷新恢复默认利润降序。

---

## 10. 右侧主要产品八种排序组合实现说明

函数：`getMidTopProductsMeta()` + `renderRightPane()`。

| 字段 | 方向 | 标题 | 数值 |
|---|---|---|---|
| profit | desc | 主要产品（利润前三） | `￥` + formatMoney(profit) |
| profit | asc | 产品利润最低三项 | 同上 |
| qty | desc | 主要产品（销量前三） | formatQty(qty) |
| qty | asc | 产品销量最低三项 | 同上 |
| total_price | desc | 主要产品（销售额前三） | `￥` + formatMoney |
| total_price | asc | 产品销售额最低三项 | 同上 |
| purchase_price | desc | 主要产品（采购成本前三） | `￥` + formatMoney |
| purchase_price | asc | 产品采购成本最低三项 | 同上 |

数据来源：`state.midList.slice(0, 3)`，与中间表格前三条一致。  
加载期间右侧先 `renderLoading`，成功后再统一渲染，避免「新标题 + 旧数据」。  
摘要其它字段（供应商名/ID/时间/销量/金额/成本/利润/产品种类）口径未改。

---

## 11. 两种排行模式隔离说明

| 检查点 | 实现 |
|---|---|
| 工具栏 | `syncMidSortBarVisibility()` 仅 supplier 显示 |
| `buildDrillDownParams` | product 仍 qty/desc |
| `applyMidQuery` / `resetMidSort` | 产品模式直接 return |
| `renderRightPane` | 产品模式固定主要供应商+销量 |
| `switchMode` | 不清 midSort；切换后同步工具栏显隐 |

---

## 12. Ajax 请求防覆盖及右侧加载态保护说明

保留 `requestSeq: {left: 0, mid: 0}`。

`loadMidDrillDown` 发起时：

- 中栏 loading  
- **右侧同步 loading**（修复切换供应商时右侧短暂显示旧详情）  
- 失败时中/右均 `renderErrorState`，不恢复上一供应商主要产品  

成功回调仍比对 `seq !== state.requestSeq.mid`，旧请求丢弃。

---

## 13. 顶部查询期间旧请求提前失效说明

`applyQuery` / `resetFilters`（校验通过后）：

1. 更新已生效筛选状态  
2. **立即** `clearSelection()`（内部 `requestSeq.mid++`，清空中/右）  
3. 再 `loadLeftRank()` → 成功则 `autoSelectFirstValidRow()`  

避免：筛选已变、左栏未回、旧 mid 回写到新条件页面。  
校验失败（如自定义时间不完整）**不**清空现有结果。  
左栏失败时中/右已空闲，不残留旧供应商数据。

顶部重置使用 `resetMidSortStateToDefault` 而非 `resetMidSort`，避免额外中间请求。

---

## 14. 未分类供应商请求保护说明

`selectLeftRow` 选中未分类时新增：

```javascript
state.requestSeq.mid++;
```

防止「有效供应商 mid 未完成 → 点未分类」时旧请求覆盖未分类提示。

---

## 15. 统计口径未改变的依据

- 未修改 `SupplyChain.php` / `SupplyChainService.php`  
- 未改审核、时间字段、分组、利润分摊、`allocated_profit`  
- 仅前端传入已有白名单内的 `sort_field` / `sort_order`  
- 利润展示仍用后端返回的 `profit`，未用 `sub_profit`、未前端重算  
- 同一供应商同一时间范围改排序只改变顺序，不改变各项数值计算  

---

## 16. 实际测试结果及测试方式

### 环境说明

尝试访问本地站点 `http://guoneizuixinone.hnyugong.com/`：

- Nginx 在监听 80  
- PHP-CGI / xp.cn_cgi 存在，但页面返回 **502 Bad Gateway** / 连接失败  
- **未能完成真实登录后的浏览器功能测试**  

### 已执行的检查

| 检查项 | 方式 | 结果 |
|---|---|---|
| Git Diff 范围 | `git diff --name-only` | 仅 `index.html` 业务变更 |
| JS 语法 | 抽取 `<script>` 后 `node --check` | **通过** |
| 关键符号/函数存在性 | 静态检索 | **通过** |
| 未改 PHP/库表 | Git + 文件范围约束 | **通过** |

### 测试用例判定汇总（按提示词 A–G）

| 组别 | 总数 | 实际运行通过 | 静态检查通过 | 失败 | 尚未测试 |
|---|---|---|---|---|---|
| A 默认行为 | 4 | 0 | 4（逻辑/默认值） | 0 | 4（浏览器） |
| B 中间独立排序 | 13 | 0 | 13（代码路径） | 0 | 13 |
| C 顶部及切换联动 | 8 | 0 | 8（代码路径） | 0 | 8 |
| D 右侧主要产品 | 9 | 0 | 9（映射表完整） | 0 | 9 |
| E 产品模式回归 | 8 | 0 | 8（隔离守卫） | 0 | 8 |
| F Ajax/异常 | 14 | 0 | 14（seq/loading） | 0 | 14 |
| G 界面及代码 | 10 | 0 | 3（G07/G08/G09） | 0 | 7（界面） |
| **合计** | **66** | **0** | **约 59 项静态可核对** | **0** | **约 63 项需浏览器** |

说明：静态“可核对”≠浏览器实测通过；上表「实际运行通过」严格为 **0**。G07/G08/G09 以 Git/范围检查为准，记为静态确认通过。

---

## 17. 尚未验证的项目

几乎全部 A–F 交互用例及 G 组界面项（工具栏换行、无横向滚动、无控制台报错、无重复绑定的运行时确认）均需用户在可登录环境下用浏览器验收。

特别依赖真实数据的项：负利润/零利润排序位置、不足三个产品展示、多供应商连续切换的网络时序。

---

## 18. Git Diff 检查结果

```
application/admin/view/supply_chain/index.html | 188 ++++++++++++++++++++++++-
1 file changed, 181 insertions(+), 7 deletions(-)
```

工作区状态：

- `M application/admin/view/supply_chain/index.html`（本次实施）  
- `?? 内贸CRM_供应商排行中间产品独立排序功能分析报告.md`（第一阶段已有未跟踪文件，未改动）  
- 本报告为新增 Markdown  

**无其它业务文件误改。未执行 commit / push / 部署。**

---

## 19. 已知风险及遗留问题

1. **本地 502**：本机未能完成浏览器联调，存在运行时边角问题需用户验收发现的风险。  
2. **顶部重置后双次 `clearSelection`**：`resetFilters`/`applyQuery` 先 clear，`autoSelectFirstValidRow` 再 clear，行为正确但 mid seq 会多递增一次，无功能副作用。  
3. **中栏失败时右侧仅错误态**：不再渲染选中供应商骨架摘要；符合“不展示旧主要产品”，若需失败时仍显示供应商名，可后续微调。  
4. **未使用 storage**：符合需求，刷新后中间排序回默认。  

---

## 20. 是否具备交付给用户进行本地浏览器验收的条件

**具备。**

代码改动范围符合授权；功能链路按需求实现；无后端/库表改动。请用户在 phpstudy/Nginx+PHP 正常、可登录后台后，按 A–G 清单验收。

---

## 21. 后续正式服务器部署涉及的文件清单

仅需部署：

1. `application/admin/view/supply_chain/index.html`

（实施报告与分析报告为文档，非运行依赖。）

---

## 附录：关键函数锚点

| 主题 | 函数 |
|---|---|
| 中间参数 | `buildDrillDownParams` |
| 中间查询/重置 | `applyMidQuery` / `resetMidSort` / `resetMidSortStateToDefault` |
| 工具栏 | `syncMidSortBarVisibility` / `syncMidSortDraftToUI` |
| 右侧联动 | `getMidTopProductsMeta` / `renderRightPane` |
| 加载保护 | `loadMidDrillDown`（右栏 loading） |
| 未分类保护 | `selectLeftRow`（`requestSeq.mid++`） |
| 顶部提前失效 | `applyQuery` / `resetFilters` → `clearSelection` |

---

*第二阶段实施完成。未提交 Git、未推送、未部署正式服务器。等待用户本地浏览器验收。*
