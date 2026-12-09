# 内贸CRM——供应商排行榜全部分页数据 Excel 导出功能分析报告

> **报告日期**：2026-12-09  
> **阶段**：第一阶段（只读分析）  
> **结论先行**：**具备进入第二阶段的条件**。可复用 `SupplyChainService::getSupplierRank()` + `sortAndPaginate()`（`limit=0` 不分页），复用已安装的 **PhpSpreadsheet 1.29.11** 生成真正 `.xlsx`；预计最小改动 **2 个业务文件**（前端视图 + Controller），**原则上不改 Service / Composer / 数据库结构**。权限节点策略需用户确认。

---

## 1. 本次需求理解

在「供应链管理 → 供应链分析 → **供应商排行**」模式下，于左侧「供应商排行」标题右上角增加「导出Excel」按钮。

点击后，按**顶部已生效**的筛选与排序条件，导出左侧供应商排行的**全部聚合结果**（不受当前页 50 条限制），生成可被 Microsoft Excel / WPS 正常打开、编辑、计算、筛选的真正 `.xlsx` 文件。

明确不导出：产品排行模式左侧榜、中间榜、右侧摘要、订单明细、顶部汇总卡片。

本阶段仅分析，不改业务代码、不改库、不装依赖、不提交、不实施第二阶段。

---

## 2. 当前页面结构与最新代码状态

### 2.1 页面结构

`application/admin/view/supply_chain/index.html` 为供应链分析单页工作台：

| 区域 | 内容 |
|---|---|
| 顶部模式切换 | 产品排行 / 供应商排行 |
| 筛选栏 | 时间、关键字、排序、查询/重置、月份快捷 |
| 汇总卡片 | 供应商数 / 产品数 / 销量 / 金额 / 成本 / 利润 |
| 左栏 | 供应商排行（分页，`LEFT_LIMIT=50`） |
| 中栏 | 当前供应商产品排行 + **独立排序工具栏**（已上线） |
| 右栏 | 供应商详情摘要（主要产品跟随中栏排序） |

左侧供应商排行标题区当前仅为标题，尚无导出按钮：

```214:216:application/admin/view/supply_chain/index.html
            <div class="sc-col-header">
                <span class="sc-col-title" id="scLeftTitle">产品排行</span>
            </div>
```

### 2.2 Git / 代码基线

- 最近相关提交：`d03e335`（供应商排行中间产品独立排序）
- 本阶段分析时工作区 `git status` 干净（无未提交修改需保护；若后续出现其他改动，实施阶段仍须保留）
- 中间产品独立排序仅改过前端视图，后端 `getSupplierProducts` 已支持 `sort_field` / `sort_order`

---

## 3. 相关文件真实路径

| 角色 | 真实路径 |
|---|---|
| 前端页面 | `application/admin/view/supply_chain/index.html` |
| 控制器 | `application/admin/controller/SupplyChain.php` |
| 服务层 | `application/admin/service/SupplyChainService.php` |
| 权限基类 | `application/admin/controller/Common.php` |
| Composer 声明 | `composer.json`（`phpoffice/phpspreadsheet: ^1.29`） |
| 已安装组件 | `vendor/phpoffice/phpspreadsheet/`（`vendor/composer/installed.json` → **1.29.11**） |
| 现有导出案例 | `application/admin/controller/Client.php`（`exportCheckClientExcel`） |
| 现有导出案例 | `application/admin/controller/Operator.php`（询盘/业绩等多处导出 + Blob 前端） |
| 检查客户导出前端 | `application/admin/view/checkclient/index.html` |
| 运营导出前端 | `application/admin/view/operator/main_content.html` |
| 历史分析文档 | `docs/内贸CRM_供应商排行中间产品独立排序功能分析报告.md` |

说明：项目根目录**没有** `composer.lock`；以 `vendor/composer/installed.json` 的实际安装版本为准。未发现独立公共 Excel 工具类（无 `application/**/Excel*.php` 导出工具；仅有 `application/admin/job/ExcelImport.php` 导入任务）。

---

## 4. 左侧供应商排行榜完整查询链路

```
用户点查询/重置/翻页/切到供应商模式
  → state 写入已生效条件（applyQuery / resetFilters / switchMode / 翻页）
  → loadLeftRank()
  → POST SupplyChain/getSupplierRankData
  → SupplyChain::collectCommonParams()
  → SupplyChainService::getSupplierRank($params)
       →（可选）findMatchedSupplierIds() 两阶段 keyword
       → fetchAllocatedRows()：明细 + 正式利润分摊
       → aggregateRows()：按 supplier_id 聚合
       → sortAndPaginate()：内存排序 + 可选分页
  → JSON：data=当前页 list，count=全量 total，summary=分页前汇总
  → renderLeftPane() / renderLeftPager()
```

前端参数构建（已生效 state，非输入框草稿）：

```507:514:application/admin/view/supply_chain/index.html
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

Controller 参数收集：

```211:222:application/admin/controller/SupplyChain.php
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
```

---

## 5. 当前分页实现原理

**不是数据库分页**，而是：

1. Service 先按筛选条件拉取**全部**匹配明细并完成利润分摊、按供应商聚合；
2. 对完整聚合数组 `usort`；
3. 仅当 `limit > 0` 时用 `array_slice` 切出当前页；
4. 返回的 `total` 始终是分页前的完整分组数。

前端：

- `LEFT_LIMIT = 50`
- 排名显示：`offset + i + 1`，其中 `offset = (state.page - 1) * LEFT_LIMIT`
- 翻页只改 `state.page` 再调 `loadLeftRank()`

因此 DOM 中只有当前页最多 50 行，**禁止从 DOM 导出**。

---

## 6. `limit=0` 是否能获取全部数据（代码依据）

**可以。** `sortAndPaginate()` 真实实现：

```835:847:application/admin/service/SupplyChainService.php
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
```

| 问题 | 结论 |
|---|---|
| `limit=0` 含义 | **不分页**，返回完整排序后的 `$list` |
| 最大分页数量限制 | **无**（仅前端默认 50） |
| 隐含最大返回条数 | **无**（受内存与数据量约束） |
| 是否含未分类供应商 | **是**（聚合包含空 `supplier_id` 分组） |
| 是否全量排序后再切片 | **是** |
| 利润分摊逻辑是否保持 | **是**（分页发生在聚合之后） |

前端中栏下钻**已经在用** `limit: 0`：

```525:530:application/admin/view/supply_chain/index.html
        var params = $.extend({}, buildTimeParams(), {
            sort_field: sortField,
            sort_order: sortOrder,
            page: 1,
            limit: 0
        });
```

导出建议后端强制：

```php
$params['page'] = 1;
$params['limit'] = 0;
```

不要依赖前端传入的分页值。

**补充**：顶部「供应商数」=`summary.supplier_count`（`countValidGroups`，不含未分类）；Excel 行数应以 `total` / `count($list)` 为准，可能比供应商数多 1（含「未分类供应商」）。

---

## 7. 当前供应商排行统计口径

权威说明见 `SupplyChainService` 文件头注释，要点：

| 口径 | 规则 |
|---|---|
| 订单 | `o.check_status = 2` |
| 时间字段 | `o.order_time` |
| 时间优先级 | `month_keys` > `at_time` > `timebucket` > 默认当月 |
| 分组 | `supplier_id`；空 ID →「未分类供应商」 |
| 展示名 | 筛选范围内最近审核通过订单快照名 |
| 产品数 | 组内 `normalizeProductName` 去重，空名不计 |
| 正式利润 | `crm_client_order.profit` 整单分摊 → `allocated_profit`；**禁止**用 `sub_profit` |
| keyword | 两阶段：先匹配 supplier_id，再取这些 ID 的全部明细；无匹配直接空结果 |
| 数据范围 | Service **无**按业务员/组织过滤；谁能进页面由菜单权限决定 |

导出必须调用同一 `getSupplierRank()`，禁止另写统计 SQL。

---

## 8. Excel 导出字段及对应关系

与左侧可见列一致：

| 列 | 表头 | 来源字段 | 说明 |
|---|---|---|---|
| A | 排名 | 全量排序后 1..N | 不分页重编号 |
| B | 供应商名称 | `supplier_name` | 空则与页面一致显示「未分类供应商」 |
| C | 产品数 | `product_count` | 整数数值 |
| D | 销量 | `qty` | 可能非整数；`formatQty()` 保留最多 4 位有效小数展示逻辑，Excel 写真实数值 |
| E | 销售额 | `total_price` | 数值 + 千分位两位小数格式 |
| F | 利润 | `profit` | 正式分摊利润；数值格式同上 |

不导出：`supplier_id`、采购成本列、明细、汇总行、右侧摘要。  
仍支持按顶部已生效的 `purchase_price` 排序导出（字段在聚合结果中存在，仅表格未展示）。

---

## 9. 现有 Excel 组件名称、版本及运行环境

| 项 | 值 |
|---|---|
| 组件 | **PhpOffice/PhpSpreadsheet** |
| composer.json | `"phpoffice/phpspreadsheet": "^1.29"` |
| 本地已安装 | **1.29.11**（`vendor/composer/installed.json`） |
| PHP 要求 | `^7.4 \|\| ^8.0`（与当前 PHP 7.4.3 CLI 兼容） |
| 本地扩展 | 已检测到：`zip`、`mbstring`、`xml`/`libxml`/`SimpleXML`/`xmlreader`/`xmlwriter`、`gd` |
| 真正 XLSX | 是（`Writer\Xlsx` → OpenXML） |
| 数值单元格 | 支持（写入 int/float） |
| 冻结首行 | 支持（`freezePane('A2')`，检查客户导出已用） |
| 自动筛选 | 支持（`setAutoFilter`，检查客户导出已用） |
| 中文文件名 | 项目已用 `filename` + `filename*=UTF-8''` 双写法 |
| 浏览器下载 | 多处 `php://output` + header |
| 公共工具类 | **无**；各 Controller 内联实现 |

本地非破坏性验证：

- CLI 直接 `class_exists` 会因完整 `vendor/autoload.php` 触发 `think-queue` 与 ThinkPHP Console 依赖问题而失败；
- 对 `PhpOffice\PhpSpreadsheet\` 单独 PSR-4 加载可确认类存在（`PS_OK`）；
- Web 运行时由 ThinkPHP 正常引导，与现网 `Client`/`Operator` 导出一致，**不构成业务阻塞**；
- 本阶段**未**在浏览器端实际下载打开 Excel（不虚构联调结果）。

本地 PHP：`memory_limit=256M`，`max_execution_time=0`（CLI）。正式环境以 php.ini / phpstudy 站点配置为准，实施阶段勿擅自改全局。

---

## 10. 项目已有 Excel 导出功能案例

### 10.1 检查客户导出（表单 POST 新窗口）

- 后端：`Client::exportCheckClientExcel()`  
  - PhpSpreadsheet 建表、表头加粗、`freezePane`、`setAutoFilter`  
  - 电话列 `setCellValueExplicit(..., DataType::TYPE_STRING)`  
  - 直接 `Xlsx->save('php://output'); exit;`
- 前端：`checkclient/index.html` 动态 `<form method="POST" target="_blank">` 提交已生效 keyword  
- 权限：方法内 `canExportCheckClient()` 白名单（**不可直接复制到供应链**）

### 10.2 运营/业绩导出（fetch + Blob，推荐参考）

- 后端：`Operator::exportInquirySummary()` 等  
  - 无数据返回 JSON：`code=404, msg=当前筛选条件下暂无可导出数据`  
  - 有数据返回 XLSX 流；`outputSpreadsheet()` 处理中文文件名  
- 前端：`main_content.html` 的 `submitExportRequest` / `exportInquirySummaryExcel`  
  - `fetch` + `credentials:'same-origin'`  
  - 根据 `Content-Type` 区分 JSON 错误与文件  
  - 按钮 `exporting` 防重复、`layer.msg` loading、`finally` 恢复按钮  
  - `blob` + `<a download>` 触发下载

### 10.3 其他

- `Operator::exportToExcel`：客户列表直接输出  
- 订单页前端 `xlsx.bundle.js`：浏览器侧导出（**不推荐**用于本次全量聚合场景）

---

## 11. 推荐 Excel 文件生成方案

**方案：后端 PhpSpreadsheet 同步生成真正 XLSX（复用现有依赖，不改 Composer）。**

建议在 `SupplyChain` Controller 新增独立方法（命名建议：`exportSupplierRank`，与现有 `getSupplierRankData` 分离）：

1. 登录 / 权限校验（见第 15 节，待确认）  
2. `collectCommonParams()` 后强制 `page=1, limit=0`  
3. `$service->getSupplierRank($params)`  
4. `total==0` → JSON 提示无可导出数据（不输出空文件）  
5. 创建 Spreadsheet，工作表名：`供应商排行`  
6. 写表头 + 全量行；排名 1..N  
7. 名称列 `TYPE_STRING` + 公式注入防护  
8. 数值列写入 number；金额列 `NumberFormat` `#,##0.00`  
9. 表头加粗、浅底色、冻结首行、自动筛选、列宽  
10. 文件名：`供应商排行_YYYYMMDD_HHmmss.xlsx`（`date()`，沿用服务器时区）  
11. `ob_end_clean` + XLSX header + `php://output` + `exit`

**不修改** `SupplyChainService`（现有方法已够用）。

---

## 12. 推荐浏览器下载方案

| 方案 | 做法 | 优劣 |
|---|---|---|
| A | 后端直出 + form/`window.open` | 改动小；难区分 JSON 错误与文件；易把登录页/HTML 存成假 xlsx |
| **B（推荐）** | 后端直出；前端 **fetch + Blob**（对齐 Operator） | 可识别 JSON 错误；loading/防重复可靠；会话 cookie 正常 |
| C | 先落盘再给下载 URL | 多余临时文件与清理，本次无必要 |

**推荐方案 B**，原因：

1. 与「无数据返回 JSON、有数据返回文件」需求匹配；  
2. 可避免把错误响应误存为 `.xlsx`；  
3. 项目内已有成熟实现可抄短路径，不必抽公共库；  
4. GET 也可，但筛选参数（尤其 `at_time`、`month_keys`、keyword）更适合 **POST**，与现有供应链 Ajax 一致。

注意：导出请求应携带**发起时的参数快照**，不绑定后续 UI 变更。

---

## 13. 已生效筛选条件的复用方式

| 状态来源 | 用于导出？ |
|---|---|
| `state.timebucket / at_time / month_keys` | 是 |
| `state.keyword` | 是 |
| `state.sortField / sortOrder` | 是 |
| `state.page` | **否**（后端固定全量） |
| `#scKeywordInput` 等未点查询的草稿 | **否** |
| `midSortField / midSortOrder` | **否** |
| `selectedId` / 当前选中供应商 | **否** |

建议新增：

```javascript
function buildSupplierExportParams() {
    return $.extend({}, buildTimeParams(), {
        keyword: state.keyword || '',
        sort_field: state.sortField || 'qty',
        sort_order: state.sortOrder || 'desc'
        // 不分页；后端仍强制 limit=0
    });
}
```

与 `applyQuery` / `resetFilters` 行为对齐表（需求第 6 节）均可满足，前提是只用 `state` 而非 DOM 草稿。

---

## 14. 导出按钮及 UI 设计

位置：左栏 `.sc-col-header` 内标题右侧（利用已有 `justify-content: space-between`）。

建议 HTML：

```html
<div class="sc-col-header">
  <span class="sc-col-title" id="scLeftTitle">产品排行</span>
  <button type="button" class="btn btn-success btn-sm" id="scExportSupplierExcelBtn" style="display:none;">
    <i class="bi bi-file-earmark-excel"></i> 导出Excel
  </button>
</div>
```

行为：

- `switchMode` / `syncExportButtonVisibility`：仅 `supplier` 模式显示；  
- 不改变三栏宽度；不影响分页条；  
- 左栏 loading / `requestSeq.left` 进行中时禁用按钮；  
- 导出中禁用并改文案「导出中」，`finally` 恢复。

产品排行模式必须隐藏。

---

## 15. 导出权限及新增接口权限分析

### 15.1 现有机制

`Common::initialize()`：

1. 未登录 → 跳转登录页；  
2. `aid != 1` 时查 `auth_rule.href = controller/action`；  
3. **仅当找到规则 ID（HrefId 非空）时**，才校验用户 `auth_group.rules`；  
4. **若动作没有对应 auth_rule，则只校验登录，不校验菜单节点。**

### 15.2 本地库实际节点（只读查询）

| id | title | href |
|---|---|---|
| 370 | 供应链管理 | `SupplyChain` |
| 371 | 供应链分析 | `SupplyChain/index` |

- `SupplyChain/getSupplierRankData` 等 Ajax **均无**独立 `auth_rule`（本地 `ajax_rules=0`）。  
- 本地 `auth_group` 中**尚未**看到含 370/371 的授权记录（可能仅生产已配，或仅超管 `aid=1` 使用）；实施时需在目标环境再核对。

### 15.3 新增导出接口的权限选项（待用户确认）

| 方案 | 做法 | 风险 |
|---|---|---|
| P1（最小） | 不新增 auth_rule；与现有 Ajax 一样仅登录即可 | 知道 URL 的登录用户可下全量数据；与现状一致但导出更敏感 |
| **P2（推荐）** | 导出方法内主动校验是否拥有 `SupplyChain/index`（371）节点；可参考 Liberum 子接口绑定页面权限 | 不扩大权限面；无需新节点；需管理员已配置页面权限 |
| P3 | 新增 `SupplyChain/exportSupplierRank` 规则，后台分组勾选 | 可控最细；需改 `auth_rule` 数据并通知配置 |
| 禁止 | 复制 Client 检查客户导出白名单 | 与供应链无关，易误伤 |

前端按钮显隐不能代替服务端校验。

**数据可见范围**：Service 层无业务员维度过滤；有页面权限即见全量审核通过订单聚合。导出不会放大数据范围，但会放大「批量带走」能力 → 更应用 P2/P3。

本阶段**不**改权限库；进入第二阶段前请用户选定 P1/P2/P3。

---

## 16. Excel 公式注入安全分析

供应商名称来自订单快照，可能以 `=`、`+`、`-`、`@` 开头。

建议：

1. 名称列一律 `setCellValueExplicit(..., DataType::TYPE_STRING)`；  
2. 若首字符属于 `=+-@`，再前缀全角或半角保护（常见做法：前缀 `'` 或 `\t`），**保留原始可见名称语义**（打开后仍显示原名，不被当公式执行）；  
3. 不要用 HTML/CSV 伪 Excel。

现有 `Client::exportCheckClientExcel` 仅对电话做了 `TYPE_STRING`，未统一做公式前缀；供应链导出建议**主动加强**。

---

## 17. 数值类型及格式化方案

| 字段 | 写入类型 | 显示格式建议 |
|---|---|---|
| 排名 | int | 整数 |
| 供应商名称 | string（显式） | 文本 |
| 产品数 | int | 整数 |
| 销量 | float | 通用数字或按需小数，**勿强制取整** |
| 销售额 / 利润 | float | `#,##0.00`（单元格数字格式，不是文本千分位） |

页面 `formatQty` / `formatMoney` 仅用于展示；Excel 必须写原始数值以便 SUM / 排序 / 透视。

---

## 18. 导出状态管理与异常处理方案

复用 `layer.msg`（页面已用）+ Operator 式按钮状态：

| 场景 | 行为 |
|---|---|
| 正常 | 禁用按钮 → loading → 下载 Blob → 成功提示 → 恢复 |
| 无数据 | 后端 JSON → 前端提示「当前筛选条件下暂无可导出的数据」→ 不下载 |
| 未登录 | Content-Type/内容非 xlsx → 提示重新登录，勿存文件 |
| 无权限 | JSON「您无此操作权限」或业务 msg |
| 超时/500 | catch 提示并恢复按钮 |
| 左栏加载中 | 禁用导出，避免条件与画面短暂不一致 |
| 导出进行中改筛选 | 已发出请求使用快照参数，不受影响 |
| 连续点击 | `data('exporting')` 互斥 |

禁止固定 `setTimeout` 假装成功。

---

## 19. 全量导出性能及内存风险分析

| 问题 | 分析 |
|---|---|
| 取消分页是否加重 DB？ | **基本不加重**。DB + 分摊 + 聚合在分页前已完成；`limit=50` 只少返回切片 |
| 导出额外成本 | 多一次与列表相同的全量统计 + PhpSpreadsheet 构建（数百～数千行通常可接受） |
| 复杂度 | 明细行 O(N) 拉取/分摊/聚合；供应商分组 M≪N；Excel O(M) |
| 当前规模 | 正式约数百行供应商；未来数千行仍远小于明细量级 |
| 多用户同时导出 | 可能叠乘内存；256M 下数百～数千行一般安全 |
| 异步队列 | **本次不需要** |
| 行数上限 | 若设上限，超限必须明确失败，**禁止静默截断仍提示成功**；当前建议先不设硬顶，观察正式耗时 |

并列排序：`usort` 仅比较单一字段，相等时顺序**不稳定**；同条件再次导出，并列名次相对顺序可能与页面偶发不一致。**不要改共用排序规则**；报告为已知可接受风险。

---

## 20. 现有中间排序与右侧联动功能保护方案

| 已有能力 | 保护方式 |
|---|---|
| 中栏 `midSort*` 草稿/生效 | 导出不读写这些字段 |
| 右侧主要产品八种联动 | 不改 `getMidTopProductsMeta` / `renderRightPane` |
| `requestSeq` | 导出不占用 left/mid seq；左栏 loading 时禁用导出即可 |
| `getSupplierRankData` | 保持 JSON 分页接口不变 |
| 产品排行模式 | 隐藏导出按钮；导出接口亦可拒绝非预期误用（可选） |
| Service | 不改 |

预计只追加左栏 header 按钮与独立 JS 函数，避免改动中栏排序逻辑块。

---

## 21. 预计最小修改文件清单

| 文件 | 是否修改 | 内容 |
|---|---|---|
| `application/admin/view/supply_chain/index.html` | **是** | 按钮、显隐、参数快照、fetch 下载、状态 |
| `application/admin/controller/SupplyChain.php` | **是** | `exportSupplierRank()`（或同等命名） |
| `application/admin/service/SupplyChainService.php` | **否**（优先） | 直接复用 |
| Composer / vendor | **否** | 已有 PhpSpreadsheet |
| 数据库结构 | **否** | |
| `auth_rule` / `auth_group` 数据 | **待确认** | 见第 15 节 P2/P3 |

超出范围时须另附依据；当前分析认为 2 个业务文件足够。

---

## 22. 第二阶段具体实施步骤（草案）

1. 用户确认权限方案（P1/P2/P3）。  
2. 在 `SupplyChain.php` 新增导出方法：校验 → 强制不分页 → `getSupplierRank` → 生成 XLSX 或 JSON 空/错。  
3. 在 `index.html` 左栏标题区加绿色导出按钮；供应商模式显示。  
4. 实现 `buildSupplierExportParams` + fetch Blob 下载 + 状态机。  
5. 左栏 loading / 导出中禁用。  
6. 公式注入与数值格式落地。  
7. 本地按第 23 节 A–G 组测试。  
8. 用户验收通过后再谈提交/部署（本分析不执行）。

---

## 23. 本地测试及回归测试清单

### A. 按钮与基础

- [ ] 供应商模式显示按钮；产品模式隐藏  
- [ ] 位置在左栏标题右侧；绿钮 + Excel 图标  
- [ ] 下载为真 `.xlsx`；Excel/WPS 可开  
- [ ] 文件名 `供应商排行_YYYYMMDD_HHmmss.xlsx`；表名「供应商排行」

### B. 全部分页数据

- [ ] &lt;50 / =50 / &gt;50 / &gt;300 条  
- [ ] 第 1 / 中间 / 末页导出一致  
- [ ] 排名 1..N 连续；无漏、无重、无静默截断  
- [ ] 行数对比接口 `limit=0` 的 `count`，而非顶部供应商数

### C. 筛选与排序

- [ ] 本月/今年/上月/自定义/多月快捷  
- [ ] 供应商关键字  
- [ ] 五类顶部排序 × 升降序（含采购成本排序）  
- [ ] 改顶部未点查询 → 仍用旧条件  
- [ ] 改中栏排序 / 换选中供应商 → 导出不变  
- [ ] 重置后导出默认条件

### D. Excel 格式

- [ ] 六列表头顺序  
- [ ] 数值类型；销量小数；金额千分位格式可 SUM  
- [ ] 冻结、筛选、特殊字符、公式注入防护

### E. 统计口径

- [ ] 同条件同供应商与页面数值一致  
- [ ] 未分类规则一致；正式利润一致

### F. 权限 / 异常 / 性能

- [ ] 未登录、无权限、无数据、失败、超时  
- [ ] 连点、左栏加载中、导出中切模式/改条件  
- [ ] 大数据耗时与内存观察

### G. 回归

- [ ] 左分页、顶查询重置、中栏独立排序、右联动、产品模式、requestSeq、控制台无新增错误

---

## 24. 已知风险、技术阻塞点与待用户确认事项

### 已知风险

1. 并列排序顺序不稳定（PHP `usort`）。  
2. 导出与列表各打一次全量统计，高峰期有性能叠加。  
3. 现有 Ajax 无独立 auth_rule，导出若沿用 P1 则敏感度上升。  
4. 本地 `auth_group` 未见 370/371 授权，与生产可能不一致。  
5. CLI 完整 autoload 与 think-queue 冲突，但不影响 Web 导出路径。  
6. 无 `composer.lock`，环境版本漂移需靠 `installed.json` / 部署规范对齐。

### 阻塞点

- **无硬性技术阻塞**：组件、`limit=0`、统计复用、下载范式均已具备。  
- **流程阻塞**：权限方案需用户确认后再改库或写死校验逻辑。

### 待用户确认

1. 权限方案选 **P1 / P2 / P3**？  
2. 导出接口方法名是否采用 `exportSupplierRank`？  
3. 是否接受并列排序偶发次序差异？  
4. 是否需要导出行数硬顶（及超限失败文案）？

---

## 25. 是否具备进入第二阶段的条件

**具备。**

依据摘要：

1. `limit=0` 已由 `sortAndPaginate()` 明确支持，且中栏已在生产使用；  
2. `getSupplierRank()` 可原样复用，统计口径零分叉；  
3. PhpSpreadsheet 1.29.11 已安装，项目已有真 XLSX 导出与 Blob 错误处理范例；  
4. 最小改动面清晰（约 2 个业务文件）；  
5. 不需新 Composer 依赖、不需改表结构、不需异步队列。

请审核本报告并明确下达第二阶段实施指令（含权限方案）后再改代码。

---

## 附录：关键代码索引

| 主题 | 位置 |
|---|---|
| 左栏参数 | `index.html` `buildLeftQueryParams` |
| 已生效写入 | `index.html` `applyQuery` / `resetFilters` |
| 分页常量 | `index.html` `LEFT_LIMIT = 50` |
| 左栏表头字段 | `index.html` `renderLeftPane` |
| 中栏 limit=0 | `index.html` `buildDrillDownParams` |
| 供应商排行入口 | `SupplyChain.php` `getSupplierRankData` |
| 参数收集 | `SupplyChain.php` `collectCommonParams` |
| 聚合与汇总 | `SupplyChainService.php` `getSupplierRank` |
| 分页真相 | `SupplyChainService.php` `sortAndPaginate` |
| 权限总闸 | `Common.php` `initialize` |
| Blob 导出范例 | `operator/main_content.html` `submitExportRequest` |
| 冻结/筛选范例 | `Client.php` `exportCheckClientExcel` |
