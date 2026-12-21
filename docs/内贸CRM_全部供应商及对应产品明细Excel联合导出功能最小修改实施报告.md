# 内贸CRM——全部供应商及对应产品明细Excel联合导出功能最小修改实施报告

**报告日期**：2026-12-14  
**阶段**：第二阶段（代码修改 + 非破坏性本地验证）  
**技术决定**：方案 A（单工作表 12 列）+ 方案二（单次基础明细 + 两级聚合）

---

## 1. 本次实施目标

在「供应链管理 → 供应链分析 → 供应商排行」中间产品排行标题右侧新增绿色「导出Excel」按钮，导出**全部供应商及其全部对应产品**的 12 列联合明细；左侧原有 6 列供应商/5 列产品导出保持不变。

核心约束已落实：批量获取 + 两级聚合、禁止逐供应商 N+1 下钻、复用正式利润分摊、双排序、未分类批量保留、P2 权限与 P1/P2 安全下载清理复用、同步导出。

---

## 2. 实际修改文件清单

| 文件 | 动作 |
|---|---|
| `application/admin/service/SupplyChainService.php` | 新增联合统计公开方法及少量私有辅助 |
| `application/admin/controller/SupplyChain.php` | 新增联合导出接口、完整性校验、12 列建表 |
| `application/admin/view/supply_chain/index.html` | 中间绿色按钮、互斥状态、下载复用、参数快照 |
| `内贸CRM_全部供应商及对应产品明细Excel联合导出功能最小修改实施报告.md` | 本报告（新增） |

**未修改**：Common.php、其它业务模块、公共 JS/CSS、composer、vendor、数据库、权限表、Redis/Supervisor/Nginx/PHP 全局配置。

---

## 3. Git Diff 范围

实施前基线（业务文件）：

| 文件 | 基线大小（约） |
|---|---|
| `index.html` | 66450 |
| `SupplyChain.php` | 36005 |
| `SupplyChainService.php` | 44341 |

实施后 `git diff --name-only` 仅上述三个业务文件：

```text
application/admin/controller/SupplyChain.php
application/admin/service/SupplyChainService.php
application/admin/view/supply_chain/index.html
```

`git diff --stat`：约 +828 / -36 行（三文件）。  
工作区另有第一阶段分析报告未跟踪文件，属历史保留，非本次业务改动。  
**未执行 Git 提交 / 推送 / 回滚。**

---

## 4. 新增 Service 方法实现

**位置**：`application/admin/service/SupplyChainService.php`  
**方法**：`getSupplierProductDetailRank(array $params = []): array`（约第 259 行）

附带私有辅助（仅本功能使用）：

- `buildEmptySupplierProductDetailResult()`
- `normalizeMidSortFieldForExport()` / `normalizeMidSortOrderForExport()`
- `countNestedProductRows()`

### 未改动业务行为的原有公开方法

- `getSupplierRank()`
- `getProductRank()`
- `getProductBreakdownBySupplier()`
- `getSupplierBreakdownByProductName()`
- `getSupplierBreakdownByProduct()`

### 直接复用的现有私有方法（未改实现）

`findMatchedSupplierIds`、`fetchAllocatedRows`、`fetchRows`、`allocateProfitToRows`、`loadFullOrderItemsForAllocation`、`allocateOrderProfitToItems`、`aggregateRows`、`aggregateRowsByProductName`、`normalizeProductName`、`sortAndPaginate`、`resolveLineProfit`、`applyTimeFilter` 等。

---

## 5. 批量获取及两级聚合执行链路

```text
keyword 两阶段（同 getSupplierRank）
  → fetchAllocatedRows() 一次
  → aggregateRows(supplier_id) 供应商汇总
  → 按 trim(supplier_id) 分桶
  → 每桶 aggregateRowsByProductName()
  → sortAndPaginate(供应商, 顶部 sort_field/order, limit=0)
  → 每家 sortAndPaginate(产品, mid_sort_field/order, limit=0)
  → 返回嵌套 suppliers[]
```

正式导出链路**不**调用 `getSupplierRank()` 做完整性校验，**不**循环 `getProductBreakdownBySupplier()`。

---

## 6. 实际数据库查询次数分析

与一次全量 `getSupplierRank` 同阶：

1. 关键字非空时：`findMatchedSupplierIds` 预查 1 次  
2. 主明细：`fetchRows` 1 次  
3. 整单分摊：`loadFullOrderItemsForAllocation` 按订单 ID 每 500 一批（内部原有逻辑）

**不能**把「一次 `fetchAllocatedRows`」表述为「整个导出只执行一次 SQL」。

本机真实库今年范围：`allocated_rows=122`，供应商 9 家；统计耗时约 9～39ms 量级（CLI）。

---

## 7. 避免 N+1 的代码依据

Service 中仅一次 `fetchAllocatedRows`，其后纯内存分桶与聚合；不存在：

```php
foreach ($suppliers as $supplier) {
    $service->getProductBreakdownBySupplier(...);
}
```

Controller `exportSupplierProductDetailRank()` 仅调用 `getSupplierProductDetailRank()` 一次。

---

## 8. 正式订单利润分摊复用依据

联合统计走既有链路：

`fetchAllocatedRows` → `fetchRows` → `allocateProfitToRows` → `loadFullOrderItemsForAllocation` → `allocateOrderProfitToItems`

聚合利润仍经 `resolveLineProfit()` 读 `allocated_profit`。未重写分摊公式，未用 `sub_profit` 或「销售额−采购」替代。

---

## 9. 跨供应商订单利润专项验证

真实库今年存在跨供应商订单 `order_id=117`（sidA=90, sidB=50）：

- 批量结果中 sidA 各产品 `profit` 与 `getProductBreakdownBySupplier(90)` **完全一致**
- 关键字筛选命中 sidA 后，供应商汇总利润与全量中 sidA 利润一致：`26465799.33`

结论：筛选子集不会把本属其他供应商的利润重新分摊给当前供应商。

---

## 10. 供应商关键字两阶段规则保护

与 `getSupplierRank` 相同：

1. `findMatchedSupplierIds`（时间范围内 `supplier_name LIKE`，排除空 ID）  
2. `supplier_id IN (...)` 取这些供应商全部明细  

无匹配时直接返回空结构，不降级全量。关键字不作用于 `product_name`。

---

## 11. supplier_id 与 product_name 对应关系

内部关联：

```text
trim(supplier_id)  →  normalizeProductName(product_name)
```

- 空 `supplier_id` → 未分类供应商组  
- 不同 ID 同名不合并  
- Excel 不输出 `supplier_id` 列；排名 + 名称供人工识别  

---

## 12. 未分类供应商处理

采用**批量保留**：从同一批已分摊明细中取空 ID 桶，不受 `getSupplierProducts()` 空 ID 拦截影响。页面原有「未分类不可下钻」交互未改。

本地今年范围无未分类供应商（记为 N/A，代码路径已实现）。

---

## 13. 未分类产品处理

`aggregateRowsByProductName` 保留空名为「未分类产品」；不静默过滤。  
`product_count` 仍不含未分类产品名——C 列可能小于展开行数，属原口径，未为对齐而修改。

本地今年样本未出现未分类产品（N/A）。

---

## 14. 特殊空明细防御

若供应商汇总存在但产品列表为空 / 分桶键不一致 / 排序后丢失 / 残留未消费分桶：  
**抛出 RuntimeException，拒绝导出**，并计 `empty_product_supplier_rows`（当前逻辑下正常路径恒为 0）。

---

## 15. Service 返回数据结构

```php
[
  'suppliers' => [ /* supplier_id, supplier_name, product_count, qty, total_price, purchase_price, profit, products[] */ ],
  'total_suppliers' => int,
  'total_details' => int,
  'allocated_rows' => int,
  'empty_product_supplier_rows' => int,
]
```

Controller 再展开写 Excel，避免额外长期保留完整 12 列副本。

---

## 16. 生产运行时完整性校验

`validateSupplierProductDetailIntegrity()`（Controller 约第 925 行）检查：

- 供应商数量声明一致  
- 无重复分组键  
- products 数组存在  
- 空明细行计数一致  
- `total_details` 与实际产品行一致  

**不**再调 `getSupplierRank` / 逐家下钻。

另：XLSX 行上限（含表头）`1048576`；超限明确失败。

---

## 17. 本地新旧统计基准对比

在同一真实库、今年范围下：

| 对比项 | 结果 |
|---|---|
| 供应商 ID 集合 vs `getSupplierRank(limit=0)` | 一致（9=9） |
| 供应商各字段 | 0 mismatch |
| 全部 9 家产品集合/字段 vs `getProductBreakdownBySupplier` | 0 fail |
| 中间 `purchase_price asc` 排序 | 与下钻一致 |
| 顶部 `profit desc` 供应商顺序 | 一致 |

**结论：真实业务库统计一致性已验证通过（当前库规模）。**

---

## 18. 实际金额舍入差异及容差依据

抽样 9 家：`sum(产品.profit)` 与 `供应商.profit` 最大绝对差 **0.0000**。  
新旧接口同字段按输出精度严格相等（容差仅用于浮点比较 `1e-4`，未掩盖业务差异）。

---

## 19. 顶部及中间双重排序实现

- 顶部：`sort_field` / `sort_order` → `sortAndPaginate`（供应商）  
- 中间：`mid_sort_field` / `mid_sort_order` → 白名单 `profit|qty|total_price|purchase_price`，非法恢复 `profit/desc`；每家产品独立排序  
- 忽略草稿 `midSortFieldDraft` / `midSortOrderDraft`  
- 未改 `sortAndPaginate()` 本体  

---

## 20. 新增 Controller 导出接口

`exportSupplierProductDetailRank()`（约第 481 行）流程：

权限 → PhpSpreadsheet 检查 → `collectCommonParams` + 本接口扩展 mid 排序 → `page=1,limit=0` → Service → 空数据/完整性/行上限 → 建表 → `scspd_` 临时文件 → shutdown 注册 → Writer → 日志 → `outputRankXlsxFile(...)`  

原有 `exportSupplierRank` / `exportProductRank` / 各 JSON 接口职责与地址不变。  
`collectCommonParams()` 未改，避免影响其它接口。

---

## 21. P2 权限复用

直接复用 `canExportSupplierRank()` + `resolveSupplyChainIndexRuleId()`；校验在统计与 Excel 之前。未写死节点 ID，未改 auth 表 / Common.php。

---

## 22. Excel 单工作表 12 列字段映射

工作表名：`供应商及产品明细`

| 列 | 表头 | 来源 |
|---|---|---|
| A | 供应商排名 | 完整排序连续编号 |
| B | 供应商名称 | supplier_name |
| C | 产品数 | product_count |
| D | 供应商销量 | supplier.qty |
| E | 供应商销售额 | supplier.total_price |
| F | 供应商利润 | supplier.profit |
| G | 产品排名 | 供应商内部从 1 起 |
| H | 产品名称 | product_name |
| I～L | 产品销量/销售额/采购成本/利润 | 产品字段 |

每行完整重复 A～F；不合并单元格。

---

## 23. Excel 冻结、筛选、表头配色及批注

- A1:F1 浅蓝 `DDEBF7`；G1:L1 浅绿 `E2EFDA`；加粗居中  
- `freezePane('C2')`  
- `setAutoFilter('A1:L'.$lastDataRow)`  
- C1/D1/E1/F1 Comment：`供应商汇总值按产品明细重复显示，请勿直接跨行求和。`  

---

## 24. 数值类型及公式注入保护

- A/C/G：整数数值；D/I：销量数值；E/F/J/K/L：金额数值  
- B/H：`DataType::TYPE_STRING`  
- 本地回读验证 `B2='=1+1'` 仍为文本；`00123` / `+ABC` 可写入  

复用 `toExportFloat()`。

---

## 25. 文件名及安全下载

- 中文：`供应商及产品明细排行_YYYYMMDD_HHmmss.xlsx`  
- ASCII：`supplier_product_detail_rank_...xlsx`  
- 复用 `outputRankXlsxFile($tmpFile, '供应商及产品明细排行', 'supplier_product_detail_rank')`  

---

## 26. 临时文件清理

- 前缀：`scspd_`（新建）；`scsr_` / `scpr_` 不变  
- `createSecureTempFilePath` → 立即 `registerSupplierRankTempFileCleanup` → Writer → 输出前/exit 前 unlink + finally + shutdown  

---

## 27. 中间新增导出按钮

- ID：`scExportSupplierProductDetailExcelBtn`（绿色 success）  
- 仅供应商模式显示；产品模式隐藏  
- 左侧 `scExportSupplierExcelBtn` 未改 ID/颜色/位置  
- 局部 Flex：`sc-col-header-main` + `min-width:0` + ellipsis，长名称不挤掉按钮  

---

## 28. 双按钮导出互斥状态

- `state.exporting` + `state.exportingType`（`''|left|supplier_product_detail`）  
- 任一导出中：两按钮均禁用；仅当前类型显示「导出中...」  
- 结束后清空 type 并 `syncExportButtonState()`（按 leftReady/leftTotal/mode 恢复）  

联合导出启用**不依赖** selectedId / midList / midLoading / 下钻是否成功。

---

## 29. 前端下载机制复用

抽取 `runRankExcelDownload(options)`，左侧 `exportRankExcel()` 与中间 `exportSupplierProductDetailExcel()` 共用：

fetch POST、same-origin、120s AbortController、JSON/HTML 识别、Blob/ZIP 签名、Content-Disposition、Object URL、finally 状态恢复。

---

## 30. 导出参数及文件名快照

发起时固定：`exportType`、`exportUrl`、`postData`（含顶部已生效筛选排序 + `mid_sort_*`）、`fallbackName`。  
不含 selectedId、分页、草稿排序。后续改筛选/切模式不改变已发出请求。

---

## 31. 实际 XLSX 生成和回读结果

今年全量联合 Excel（反射调用真实 `buildSupplierProductDetailSpreadsheet`）：

- 文件大小：9537 字节  
- 单工作表、12 列表头、行数 11=total_details  
- 冻结 C2、筛选 A1:L12、蓝绿表头、C～F 批注  
- 排名规则、数值类型、公式注入文本保护均通过  
- 原 6 列 / 5 列建表回归通过  

临时验证文件路径示例：`C:\Users\ADMINI~1\AppData\Local\Temp\scspd_verify_20261214_155636.xlsx`

---

## 32. 实际统计一致性测试结果

独立 CLI 脚本（跑完已从业务目录删除，结果 JSON 在系统临时目录）：

**PASS=29 FAIL=0**

覆盖 A01～A04、A07/A08、A09～A11、A13、双重排序、空关键字、Excel D 组多项、H01/H02、性能快照等。

---

## 33. 性能耗时、文件大小及峰值内存

| 范围 | suppliers | details | allocated_rows | stat_ms | 备注 |
|---|---|---|---|---|---|
| 本月 | 1 | 1 | 1 | ~4 | CLI |
| 今年 | 9 | 11 | 122 | ~9～39 | CLI；build_ms≈87；xlsx≈9.5KB |
| 2020-01-01～2026-12-31 | 11 | 15 | 159 | ~11 | peak_mem≈6～14MB |

当前真实库供应商规模远小于 50/300；**未能**用真实数据验证「>50 / >300 家」性能。  
查询次数不随供应商数变为逐家下钻（代码结构保证）。

日志前缀：`[SupplyChain] exportSupplierProductDetailRank`

---

## 34. 原有 5 列及 6 列 Excel 回归结果

- `buildSupplierRankSpreadsheet`：表头「排名,供应商名称,产品数,销量,销售额,利润」，工作表「供应商排行」  
- `buildProductRankSpreadsheet`：表头「排名,产品名称,销量,销售额,利润」，工作表「产品排行」  
- 两方法业务逻辑未改（仅新增并列方法）  

---

## 35. 原有业务功能保护情况

未改：分页、时间/关键字/月份筛选、顶部与中间排序草稿隔离、模式切换、右侧联动、Ajax requestSeq、未分类页面交互、原导出接口与临时前缀。  
联合导出不触发无关左右栏重查。

---

## 36. 尚未验证及失败项目

| 项 | 状态 |
|---|---|
| 真实库 >50 / >300 供应商规模 | **尚未验证**（库内最多约 11 家） |
| 未分类供应商/产品真实样本 | 今年范围无数据（代码已实现） |
| 真实浏览器点击导出 / 登录态 / 权限账号矩阵 | **尚未验证**（需人工） |
| WPS/Excel GUI 打开与透视表 | **尚未验证**（已 IOFactory 回读） |
| Web/FPM 超时与 memory 与 CLI 差异 | **尚未验证** |
| E 组权限账号实打 | **尚未验证**（代码复用 P2） |
| 失败项 | **无**（本地脚本 29/29 通过） |

---

## 37. 已知风险及技术阻塞

1. 同步导出；数据量显著增长时受 Web 超时/内存约束（当前库很小，无阻塞）。  
2. CLI `max_execution_time=0` ≠ FPM 无限制。  
3. 页面级 `state.exporting` 非跨标签/跨账号锁。  
4. 本机真实库供应商极少，大规模性能需上线前用更大环境验收。  

无必须越权改文件的技术阻塞。

---

## 38. 是否具备本地浏览器验收条件

**具备。**

- 站点 vhost：`guoneizuixinone.hnyugong.com`  
- root：`F:/phpstudy_pro/WWW/guoneizuixinone/final-version-of-crm/public`  
- 本机 Nginx 根路径可访问（HTTP 200）  
- 需登录后进入：供应链管理 → 供应链分析 → **供应商排行**，验证中间绿色按钮与双导出  

本次代理未代替完成登录后的浏览器点击验收。

---

## 39. 正式服务器预计部署文件清单

1. `application/admin/service/SupplyChainService.php`  
2. `application/admin/controller/SupplyChain.php`  
3. `application/admin/view/supply_chain/index.html`  

无需：composer 变更、DB 迁移、权限节点、Redis/Supervisor、公共静态资源。

---

## 附：语法检查

```text
php -l SupplyChain.php          → No syntax errors
php -l SupplyChainService.php   → No syntax errors
node --check（抽取页内 JS）    → 通过
```

## 附：关键代码位置速查

| 能力 | 位置 |
|---|---|
| 批量两级聚合 | `SupplyChainService::getSupplierProductDetailRank` ≈ L259 |
| 联合导出入口 | `SupplyChain::exportSupplierProductDetailRank` ≈ L481 |
| 完整性校验 | `SupplyChain::validateSupplierProductDetailIntegrity` ≈ L925 |
| 12 列建表 | `SupplyChain::buildSupplierProductDetailSpreadsheet` ≈ L999 |
| 中间按钮 / 互斥 / 快照下载 | `supply_chain/index.html` |

---

**实施结论**：第二阶段已按授权范围完成最小修改；真实库新旧统计一致、跨供应商利润保护、12 列 XLSX 生成回读与原 5/6 列回归均通过。请审核本报告与三文件后进行浏览器与 Excel 人工验收。未提交 Git、未部署正式服务器。
