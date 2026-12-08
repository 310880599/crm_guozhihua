# 豫工内贸 CRM 询盘来源与运营端口停用后统计完整性专项只读分析报告

> 性质：**严格只读**。本轮未修改任何业务代码、未改库、未改渠道状态、未 commit/push。  
> 分析范围：四个询盘汇总入口相对受控停用（`status=0` 启用 / `status=1` 停用）的兼容性。  
> 不覆盖：订单软删除、客户软删除、发货管理。

---

## 1. 执行摘要

| 项 | 结论 |
|---|---|
| Git | `master` @ `f1ae20b`，工作区干净；停用改造已提交 |
| 业务询盘三级（入口 A/C） | 计数基于 `crm_leads.inquiry_id`，名称 map **不过滤** `crm_inquiry.status` → **停用来源历史数仍计入** `CODE VERIFIED` + `DB READ VERIFIED` |
| 运营询盘第一屏（入口 B/D） | 按 `leads.inquiry_id` 分桶，**不过滤** status → 停用来源仍出现在来源汇总 `CODE VERIFIED` + `DB READ VERIFIED` |
| 运营询盘第二/三屏 | **依赖当前** `admin.inquiry_id` / `admin.port_id`；停用端口前强制解绑 → 历史询盘在人员/端口钻取中**消失** `CODE VERIFIED` + `DB READ VERIFIED` |
| `getTotalInquiryStats` | 控制面板卡片已改为含停用分桶（本轮四个入口之外，但属同批改造） `CODE VERIFIED` |
| 四入口是否共用接口 | **否**：A/B 走 `DataStatistics/*`，C/D 走 `Operator/*`，逻辑平行复制且基础查询口径不完全相同 `CODE VERIFIED` |
| 最终判定 | **`NEEDS MINIMAL FIX`** |

**一句话**：停用不会让业务询盘「总数漏算」；但按现行「先解绑再停用」规则，运营询盘在人员/端口钻取层会出现「来源有数、下级为空」的确定性缺口。

---

## 2. Git 分支与 HEAD

| 项 | 值 | 标记 |
|---|---|---|
| 分支 | `master` | `CODE VERIFIED` |
| HEAD | `f1ae20bbcc4597f41a413cf0cfd2f7ee0e536bc5` | `CODE VERIFIED` |
| 最新提交 | `feat(inquiry): 询盘来源与运营端口受控停用及历史数据兼容` | `CODE VERIFIED` |
| 工作区 | clean（无未提交改动） | `CODE VERIFIED` |
| 与 `DataStatistics.php` 关系 | 该提交**未改** `DataStatistics.php`；实施报告称「按 ID 取名、JOIN 未滤 status → 无需改」 | `CODE VERIFIED` |
| 统计相关改动落点 | 主要改了 `Operator::getTotalInquiryStats`（去掉 `status=0` 分桶限制） | `CODE VERIFIED` |

远程：`origin`（Gitee）、`github` / `github2` / `github3` 等。当前与 `github3/master`、`origin/master` 对齐。

---

## 3. 四个统计入口映射

### 入口 A：数据统计管理 → 查看业务询盘汇总表

| 层级 | 路径 / 符号 | 行号（约） |
|---|---|---|
| 菜单页 | `application/admin/view/data_statistics/index.html` | L7 |
| 页面 | `DataStatistics::inquirySummaryTable()` → `inquiry_summary_table.html` | Controller L58–60 |
| JS Ajax | `getInquiryTeamSummaryData` / `Member` / `Channel` / `TeamSource` / `exportInquirySummary` | 视图约 L423–662 |
| Controller | `application/admin/controller/DataStatistics.php` | L1374+ |
| 基础集 | `buildInquirySummaryClientBaseQuery()`（**公开口径**，直接 `crm_leads`，注释写明不继承登录人数据权限） | L1987–2012 |
| 表 | `crm_leads`（+ `admin` JOIN 团队；渠道名 `crm_inquiry`） | — |

钻取：团队 → 业务员 → 询盘来源（`l.inquiry_id` GROUP BY）。

### 入口 B：数据统计管理 → 查看运营询盘汇总表

| 层级 | 路径 / 符号 | 行号（约） |
|---|---|---|
| 菜单页 | `data_statistics/index.html` | L8 |
| 页面 | `operationInquirySummaryTable()` → `operation_inquiry_summary_table.html` | L2747–2749 |
| JS Ajax | `getOperationInquirySummarySource/Staff/PortData`、Unknown、`exportOperationInquirySummary` | 视图约 L462–885 |
| Controller | `DataStatistics.php` | L2755–3166 及私有辅助 L3180+ |
| 基础集 | 同上 `buildInquirySummaryClientBaseQuery(..., excludeRepeat=false)` | L2762 |
| 人员归因 | `fetchOperationStaffRowsForInquirySummary` + `admin.port_id` ∩ `FIND_IN_SET` | L2839–2860, L3201–3219 |

钻取：询盘来源 → 运营人员 → 运营端口。

### 入口 C：控制面板 → 豫工数据统计 → 查看业务询盘汇总表

| 层级 | 路径 / 符号 | 行号（约） |
|---|---|---|
| 按钮 | `operator/main_content.html` `#showInquirySummaryBtn` | L560–561 |
| 面板 HTML | `#inquirySummarySplitLayout` | L1047+ |
| JS Ajax | **`Operator/getInquiryTeamSummaryData`** 等（不是 DataStatistics） | 约 L2299–2403 |
| 导出 | `Operator/exportInquirySummary` | 约 L2004 |
| Controller | `application/admin/controller/Operator.php` | L4088+ |
| 基础集 | `buildInquirySummaryClientBaseQuery()` → `Client::buildClientSearchAllBaseQuery()`（**含登录人可见 pr_user 范围 + `l.status=1`**） | Operator L3966–4012；Client L1212–1291 |

### 入口 D：控制面板 → 豫工数据统计 → 查看运营询盘汇总表

| 层级 | 路径 / 符号 | 行号（约） |
|---|---|---|
| 按钮 | `#showOperationInquirySummaryBtn` | L565–566 |
| 面板 | `#operationInquirySummarySplitLayout` | L1303+ |
| JS Ajax | **`Operator/getOperationInquirySummary*Data`** | 约 L4544–4675 |
| 导出 | `Operator/exportOperationInquirySummary` | 约 L2124 |
| Controller | `Operator.php` | L6292+（与 DataStatistics 平行实现） |

另：控制面板还有**卡片**「业务询盘汇总」渲染 `total_inquiry_stats`（`getTotalInquiryStats`），**不属于**本轮四个「查看…汇总表」三连屏入口，但同批停用改造已修分桶。`CODE VERIFIED`

---

## 4. 是否共享后端统计接口

| 对比 | 结论 | 标记 |
|---|---|---|
| A 与 C 业务询盘 | **不共享 URL**：`DataStatistics/*` vs `Operator/*`；方法名同构、代码复制 | `CODE VERIFIED` |
| B 与 D 运营询盘 | **不共享 URL**：同上 | `CODE VERIFIED` |
| 基础查询是否一致 | **不一致**：C 走客户列表权限口径；A 为公开口径且本地库无 `is_delete` 时甚至可能不限 `status=1` | `CODE VERIFIED` |
| Service 层 | 无独立 InquirySummary Service；逻辑均在 Controller 私有方法 | `CODE VERIFIED` |
| 持久化统计缓存 | 未见 Redis/文件缓存渠道列表；仅有请求内 `static` 缓存列名/返单 ID | `CODE VERIFIED` |

因此：**不能因页面外观相似假设共用接口**；两边改统计都要双改。

---

## 5. 全部相关 Controller / Service / HTML / JS

| 角色 | 文件 |
|---|---|
| Controller | `DataStatistics.php`、`Operator.php` |
| 停用域 Service（非统计公式，但决定解绑规则） | `InquiryChannelStatusService.php` |
| 业务基础查询 Model | `Client.php::buildClientSearchAllBaseQuery`（仅入口 C） |
| 下拉启用列表 Model（统计主路径未用） | `CrmInquiry.php` / `CrmInquiryPort.php` 的 `listEnabledNames`（`status=0`） |
| HTML/JS | `data_statistics/index.html`、`inquiry_summary_table.html`、`operation_inquiry_summary_table.html`、`operator/main_content.html` |
| 本轮统计公式未改动的实施说明 | `docs/豫工内贸CRM_运营端口与询盘来源受控停用最小实施报告.md` §8 |

---

## 6. SQL 与 JOIN 状态过滤检查

### 风险对照

| 风险 | 业务询盘 A/C | 运营询盘 B/D 第一屏 | 运营第二/三屏 | 标记 |
|---|---|---|---|---|
| R1 只加载启用渠道再分桶 | **未发现**（按 leads 分组再 map 名） | **未发现** | 人员列表来自 **当前** admin，不来自渠道表 status | `CODE VERIFIED` |
| R2 端口只加载启用 | 渠道屏不按端口聚合 | N/A | `getInquiryPortNameMapForSummary` **无 status 过滤**（含停用名） | `CODE VERIFIED` |
| R3 INNER JOIN 启用渠道漏算 | 无此类 JOIN；`LEFT JOIN crm_inquiry` 仅出现在部分导出/团队来源 | 无 | 无 | `CODE VERIFIED` |
| R4 LEFT JOIN + WHERE status | 未发现对 `ci.status`/`cp.status` 的 WHERE | 未发现 | 未发现 | `CODE VERIFIED` |
| R5 多端口 CSV | 业务屏按客户 `inquiry_id` 不去按端口裂变 | 第一屏同左 | 人员屏 `FIND_IN_SET` 交集；端口屏**每条 lead 只取首个合法端口** | `CODE VERIFIED` |

### `getTotalInquiryStats`（卡片，对照）

改造前：`crm_inquiry`/`crm_inquiry_port` 带 `where status=0` 驱动分桶 → 停用后桶消失。  
改造后：含停用 + 名称追加「（已停用）」。`Operator.php` 约 L1773–1890。`CODE VERIFIED`（git diff）

### 返单 ID 查询

`getInquirySummaryRepeatInquiryIds` 按名称「返单」取 ID，**不按 status 过滤** → 返单渠道若停用仍可被排除逻辑识别。`CODE VERIFIED`

---

## 7. 业务询盘三级统计核验（团队 → 业务员 → 来源）

| # | 问题 | 结论 | 标记 |
|---|---|---|---|
| 1 | 停用来源历史是否计入业务员询盘数？ | **是**。第三屏 `group l.inquiry_id`，map 名不过滤 status | `CODE VERIFIED` + `DB READ VERIFIED`（郭志华下 inquiry_id=24 仍有 1） |
| 2 | 停用端口是否影响团队询盘数？ | **原则上否**。团队/成员计数不依赖 `crm_inquiry_port.status` | `CODE VERIFIED` |
| 3 | 团队汇总 = 下级业务员之和？ | 同一次基础集 + group 口径下应相等；C 另有排除名单钩子（当前为空数组） | `DESIGN INFERENCE`（浏览器未点验） |
| 4 | 业务员总数 = 渠道明细之和？ | `count(distinct l.id)` 按 inquiry_id 分组，应相等 | `DESIGN INFERENCE` |
| 5 | 未分类/孤立渠道 | `inquiry_id<=0` →「未分类」；ID 存在但名缺失 →「其他」；**记录仍在 crm_inquiry 时不会因停用变「其他」** | `CODE VERIFIED` |
| 6 | 多端口是否重复计客户？ | 业务三级按客户行计数，不按端口展开 | `CODE VERIFIED`；库中 `multi_port_leads=0` |
| 7 | 时间范围 | `timebucket` / `at_time` / `month_keys` 继承到各级 Ajax | `CODE VERIFIED` |
| 8 | 权限差异 | **A 与 C 不同**：C 受客户列表可见范围；A 公开口径 | `CODE VERIFIED` |
| 9 | 停用渠道名称展示 | 显示原名，**无「（已停用）」后缀**（与卡片统计不一致） | `CODE VERIFIED` → **P2** |
| 10 | 导出 | `collectInquirySummaryExportData` 同口径 map 名，含停用来源计数 | `CODE VERIFIED` |

---

## 8. 运营询盘三级统计核验（来源 → 人员 → 端口）

| # | 问题 | 结论 | 标记 |
|---|---|---|---|
| 1 | 停用来源后，来源汇总是否仍含历史客户？ | **是**（按 `l.inquiry_id` 分桶） | `CODE VERIFIED` + `DB READ VERIFIED`（bucket 24 → 1） |
| 2 | 停用端口后，人员汇总是否仍统计该端口历史？ | **否（在现行解绑规则下）**。人员计数 = 当前 `admin.port_id` ∩ leads | `CODE VERIFIED` + `DB READ VERIFIED` |
| 3 | 运营解绑后历史能否归因？ | **不能**归因到原运营账号 | `CODE VERIFIED` |
| 4 | 是否依赖当前 `admin.port_id`？ | **是**（代码注释亦写明对齐「账号配置端口」） | `CODE VERIFIED` |
| 5 | 解绑后历史是否从人员层消失？ | **是**。测试来源 24 已无任何 `admin.inquiry_id=24` | `DB READ VERIFIED` |
| 6 | 停用端口能否继续钻到端口明细？ | 经人员钻取：**不能**（无人员行可点）；端口名 map 本身含停用，但 lead 进不了人员 scope | `CODE VERIFIED` + `DB READ VERIFIED` |
| 7 | 人员合计 vs 来源总数 | **可不一致**：来源按 lead 全量；人员仅统计「当前有交集」的 lead；重叠端口可重复计入多人 | `CODE VERIFIED`（设计态） |
| 8 | 端口明细 vs 人员合计 | 同人员 scope 下端口按「每 lead 一个桶」聚合，合计应等于该人员计数 | `DESIGN INFERENCE` |
| 9 | 停用父来源是否变空白/未分类？ | **否**；仍显示 `inquiry_name`（无停用标注） | `CODE VERIFIED` |
| 10 | 导出一致性 | 导出复用同一套 staff/port 收集 → **与页面相同缺口** | `CODE VERIFIED` |

**设计定性（不得擅自改公式）**：运营二/三屏是「**当前运营绑定关系归因**」，不是「客户创建时历史运营快照」。停用流程强制解绑，把该设计缺口从「偶发改绑」变成「每次停用必现」。`DESIGN INFERENCE` + `CODE VERIFIED`

---

## 9. 多端口 CSV 统计影响

| 点 | 现状 | 标记 |
|---|---|---|
| 解析 | `parseCsvPortIdsForOperatorInquiry`：逗号拆分、正整数去重 | `CODE VERIFIED` |
| 人员匹配 | 多 `FIND_IN_SET` OR | `CODE VERIFIED` |
| 端口分桶 | **只取第一个落在 validPortMap 的端口**，一条客户不裂成多客户 | `CODE VERIFIED` |
| `getTotalInquiryStats` | 多端口会**按端口分别 +1**，卡片合计可能 > 客户数 | `CODE VERIFIED` |
| 本地数据 | `status=1` 且 `port_id` 含逗号的 lead：**0 条** | `DB READ VERIFIED` |

---

## 10. 历史停用来源统计

| 项 | 结果 | 标记 |
|---|---|---|
| `crm_inquiry.id=24` | `测试询盘来源`，`status=1`，org `,豫工,` | `DB READ VERIFIED` |
| 历史客户 | `crm_leads`：`id=121`，`pr_user=郭志华`，`inquiry_id=24`，`port_id=87`，`status=1`，`at_time=2026-11-27 17:36:17` | `DB READ VERIFIED` |
| 停用来源总量 | status=1 的 inquiry **1** 个；对应有效 lead **1** | `DB READ VERIFIED` |
| 业务渠道明细 | 郭志华分组含「测试询盘来源」计 1 | `DB READ VERIFIED` |
| 运营来源汇总 | inquiry_bucket=24 计 1 | `DB READ VERIFIED` |
| 启用渠道 | status=0 映射 lead 96；含停用共 97 → 启用侧未被「吃掉」 | `DB READ VERIFIED` |

---

## 11. 历史停用端口统计

| 项 | 结果 | 标记 |
|---|---|---|
| `crm_inquiry_port.id=87` | `测试运营端口`，`inquiry_id=24`，`status=1` | `DB READ VERIFIED` |
| 另两个停用端口 | 88、89（同属 inquiry 24），lead 计 0 | `DB READ VERIFIED` |
| FIND_IN_SET('87') | 1 条（与 exact `port_id='87'` 一致） | `DB READ VERIFIED` |
| 当前 admin 绑定 87 | **无** | `DB READ VERIFIED` |
| 停用前置条件 | `disablePort`：启用账号仍绑定则**拒绝停用** | `CODE VERIFIED`（Service L460–469） |

---

## 12. 运营账号当前绑定关系影响

| 场景 | 影响 | 标记 |
|---|---|---|
| 停用端口前必须解绑 | 人员/端口钻取失去匹配键 | `CODE VERIFIED` |
| 解绑后历史 lead 仍留在来源第一屏 | 是 | `CODE VERIFIED` + `DB READ VERIFIED` |
| 端口改绑给另一运营 | 历史业绩在二/三屏会「转移」到新绑定账号（原设计） | `DESIGN INFERENCE` |
| 仅停用、若未解绑 | 业务上不允许发生 | `CODE VERIFIED` |
| `admin.inquiry_id` 从 24 清掉 | 第二屏 `fetchOperationStaffRowsForInquirySummary(24)` 直接空集 | `DB READ VERIFIED` |

**本轮不建议擅自改为历史归因表**；若修复，应走「最小残差桶 / 未匹配运营」类方案并双入口同步（见 §20）。

---

## 13. 统计缓存检查

| 项 | 结论 | 标记 |
|---|---|---|
| 四入口 Ajax | 每次筛选/点击重新 POST | `CODE VERIFIED` |
| 服务端渠道列表缓存 | 无跨请求缓存启用渠道供三连屏使用 | `CODE VERIFIED` |
| static 缓存 | 列名、返单 ID（单请求生命周期） | `CODE VERIFIED` |
| 旧 JS/HTML 双版本 | A/B 独立页 vs C/D 内嵌 `main_content.html`；接口前缀不同，非「旧缓存文件」问题 | `CODE VERIFIED` |

---

## 14. 统计刷新、筛选和导出检查

| 项 | A/B | C/D | 标记 |
|---|---|---|---|
| 时间参数 | `timebucket`/`at_time`/`month_keys` | 同名参数 | `CODE VERIFIED` |
| 刷新 | 筛选按钮重拉第一屏并清空下级 | 同 | `CODE VERIFIED` |
| 钻取带参 | team_name / username / inquiry_id | 同 | `CODE VERIFIED` |
| 停用渠道可否点击钻取（业务） | 渠道为末级列表，无更深钻取 | 同 | `CODE VERIFIED` |
| 停用来源钻取（运营） | 可点进第二屏，但 staff 可能为空 | 同 | `CODE VERIFIED` |
| 导出口径 | 与同 Controller 展示同源 collect | Operator/DataStatistics 各自一份 | `CODE VERIFIED` |

---

## 15. 本地数据库只读核验结果

连接：`crmneimao@127.0.0.1`（配置见 `config/database.php`）。仅执行 SELECT/EXPLAIN。

| 检查项 | 结果 |
|---|---|
| inquiry 24 / port 87 | 均为 `status=1` |
| inquiry status 分布 | 0→7，1→1 |
| port status 分布 | 0→70，1→3 |
| lead 121 | 绑定 24+87，负责人郭志华 |
| 运营绑定 | 无 admin 指向 24/87 |
| 多端口 CSV lead | 0 |
| EXPLAIN inquiry_id/FIND_IN_SET | 约 121 行级 ALL，可接受的小表只读；`inquiry_id`/`port_id` **无独立索引** |
| 索引 | `status`、`pr_user`、`at_time`（复合）存在 |

标记：`DB READ VERIFIED`

---

## 16. 同口径统计对账矩阵

说明：下列「接口预期」按代码路径 + 只读 SQL 推演；**浏览器四入口同屏点验**标为 `NOT VERIFIED`。

时间范围建议验收：**含 2026-11-27 的自定义区间或「全部」**（lead.at_time=当天）。组织：豫工。账号：具备完整可见范围的管理员（避免 C 入口权限收缩干扰）。

| 统计入口 | 时间范围 | 顶层相关 | 下级相关 | 停用来源可见 | 停用端口钻取 | 是否一致 | 证据 |
|---|---|---|---|---|---|---|---|
| A 业务 | 含 11-27 | 团队含郭志华所在队 | 渠道含「测试询盘来源」1 | 是（无停用标） | N/A | 渠道层与 SQL 一致可期 | SQL + `getInquiryChannelSummaryData` |
| B 运营 | 同左 | 来源含 id=24 计 1 | 人员合计 **0**（无绑定） | 来源是 / 人员否 | 否 | **来源≠人员** | SQL 空 admin + StaffData 逻辑 |
| C 业务 | 同左 | 视登录人权限；超管近似 A | 同 A 应见渠道 24 | 是 | N/A | A/C 若账号权限不同则总数可不同 | 基础查询差异 `CODE VERIFIED` |
| D 运营 | 同左 | 同 B 来源 1 | 同 B 人员 0 | 同 B | 否 | 同 B | 平行代码 |

**关键测试（inquiry=24 / port=87）**

| 检查点 | 预期 | 标记 |
|---|---|---|
| 业务员渠道分类显示 | 显示「测试询盘来源」数量 1 | `DB READ VERIFIED`（待浏览器确认 UI） |
| 运营来源汇总显示 | 显示该来源 1 | `DB READ VERIFIED` |
| 端口明细显示 | 经人员路径：**看不到 87** | `CODE VERIFIED` + `DB READ VERIFIED` |
| A/B 与 C/D 重复计 | 各自独立请求，不互相双计；同用户打开两入口各算一次展示 | `DESIGN INFERENCE` |
| 导出 | 业务导出含该渠道；运营导出源 sheet 有、staff/port sheet 无对应行 | `CODE VERIFIED` |

---

## 17. 现有截图与数据库结果是否一致

本轮**未附带用户截图比对**。  
数据库与代码推演一致：来源层有 1、人员层 0。  
浏览器 UI 截图一致性：`NOT VERIFIED`（见 §25 清单）。

---

## 18. 已确认的统计错误 / 缺口

### P1-1：运营二/三屏在「解绑 + 停用」后丢失历史端口归因（可钻取性/完整性）

- **文件**：`DataStatistics.php` / `Operator.php`  
  - `getOperationInquirySummaryStaffData`（约 DS L2828、Op L6365）  
  - `getOperationInquirySummaryPortData`（约 DS L2899、Op L6437）  
  - `fetchOperationStaffRowsForInquirySummary`（约 DS L3201）  
- **当前逻辑**：先查当前运营账号（`group_id=yygid=12` 且 `inquiry_id` 匹配），再按 `admin.port_id` 与 leads `FIND_IN_SET` 计数。  
- **触发**：`InquiryChannelStatusService::disablePort` 要求启用账号先解绑（约 L460–469）；随后停用。  
- **影响**：入口 B、D 及两边导出；来源总数仍在，人员/端口历史明细空；团队运营对账「来源合计 vs 人员合计」缺口被放大。  
- **与停用改造关系**：不是 JOIN status 漏算，而是**停用门禁 × 当前绑定归因**的结构性缺口。  
- 标记：`CODE VERIFIED` + `DB READ VERIFIED`

### P2-1：三连屏停用渠道无「（已停用）」展示

- 业务 `getInquiryChannelSummaryData`、运营 `getOperationInquirySummarySourceData`、导出 map 均只取 `inquiry_name`。  
- 卡片 `getTotalInquiryStats` 已标注。体验不一致。  
- 标记：`CODE VERIFIED`

### 非本轮引入、但对账需知

- **A/C 基础口径不一致**（公开 vs 客户列表权限 + status）：可能导致两入口数字不同 → **不能直接判 Bug**。`CODE VERIFIED`  
- **运营人员层可能重复计数同一 lead**（多运营端口配置重叠）：原设计。`CODE VERIFIED`

---

## 19. 尚未确认的潜在风险

| 风险 | 说明 | 标记 |
|---|---|---|
| 浏览器同屏对账 | 未做人工点验四入口 | `NOT VERIFIED` |
| 正式服数据量 | FIND_IN_SET 全表对大表的性能 | `NOT VERIFIED` |
| 历史硬删除残留 ID | inquiry 已物理删时显示「其他/ID:」 | 本地未测到；`DESIGN INFERENCE` |
| 卡片 `getTotalInquiryStats` 多端口合计膨胀 | 本地无多样本 | `CODE VERIFIED` 逻辑 / `NOT VERIFIED` 业务影响 |
| 入口 A 是否应补 `status=1` | 公开口径是否有意包含非 1 | 需产品确认 `NOT VERIFIED` |

---

## 20. 具体最小修复建议（只建议，本轮不改）

### 针对 P1-1（推荐最小、保留「当前绑定」主口径）

在 **DataStatistics 与 Operator 两侧同步**：

1. 保持第一屏按 `leads.inquiry_id` 不变。  
2. 第二屏在现有「当前运营人员」行之外，增加残差行，例如 **「未匹配运营（含已解绑/停用端口）」**：  
   `来源桶 lead 集合 − 已被任一人 FIND_IN_SET 命中的 lead`。  
3. 第三屏对该残差：按 `crm_inquiry_port`（**含 status=1**）名称分桶展示历史端口，并标注「已停用」。  
4. 导出 staff/port sheet 同步残差。  
5. **不改** `disablePort` 解绑门禁；**不建**历史归因表（除非产品单独立项）。

| 项 | 建议 |
|---|---|
| 是否改统计 SQL | 是（第二/三屏及导出 collect；第一屏可不改） |
| 是否改前端 | 建议：残差行样式/不可当作正常运营点击的提示（P2 可后置） |
| 是否改库结构 | **否** |
| 是否双入口 | **必须** DataStatistics + Operator |
| 验证 | 用 inquiry=24：来源=1，人员残差=1，端口 87（已停用）=1；启用渠道数字不变 |

### 针对 P2-1

map 名称时读取 `status`，非 0 追加「（已停用）」；与 `getTotalInquiryStats` 对齐。双入口 + 导出。

### 备选（更大改动，不推荐本轮）

引入运营归因历史表 / 快照 → 超出「最小修复」，需单独立项。

---

## 21. 是否需要修改统计 SQL

**是（针对运营二/三屏及导出）**。业务询盘三级与运营第一屏 SQL **不必为 status 过滤而改**。

---

## 22. 是否需要修改前端

**非必须即可先修后端残差**；若要展示停用标签/残差文案，则前端轻微配合。`DESIGN INFERENCE`

---

## 23. 是否需要修改数据库结构

**否**（当前证据下）。索引优化属性能项，非停用兼容门禁。

---

## 24. 对正式服务器的风险评估

| 风险 | 级别 | 说明 |
|---|---|---|
| 业务询盘业绩因停用少算 | 低 | 代码路径不按 status 丢 leads |
| 运营来源总数因停用少算 | 低 | 同上 |
| 运营人员/端口钻取与导出缺历史 | **中高** | 每正式停用并解绑一次就会产生残差；测试数据已复现 |
| 发布本只读报告 | 无运行时风险 | — |
| 若按 §20 热修 | 中 | 须双入口回归；勿改第一屏总数公式 |

---

## 25. 本地浏览器后续验收清单

1. 超管登录，时间含 `2026-11-27`。  
2. **入口 A**：找到郭志华团队 → 郭志华 → 渠道「测试询盘来源」=1。  
3. **入口 C**：同条件对比总数是否因权限与 A 一致。  
4. **入口 B**：来源「测试询盘来源」=1 → 点入人员是否为空 → 记录来源合计 vs 人员合计。  
5. **入口 D**：重复步骤 4。  
6. 两边导出：源 sheet 有、人员/端口无 87。  
7. 抽查一启用渠道（如竞价 id=10）停用前后数量不变（只读对比，勿真停用生产渠道）。  
8. 控制面板卡片 `total_inquiry_stats` 是否出现「测试询盘来源（已停用）」类文案。  
9. 刷新/改时间后钻取参数是否继承。  
10. 将截图与本报告 §16 矩阵勾稽。

---

## 26. 最终结论

**`NEEDS MINIMAL FIX`**

依据：

1. `CODE VERIFIED`：业务询盘与运营第一屏不因 `status=1` 漏计历史 leads。  
2. `CODE VERIFIED` + `DB READ VERIFIED`：运营第二/三屏依赖当前绑定；测试来源 24 / 端口 87 在解绑停用后，来源有 1、人员/端口钻取为空——属确定性缺口。  
3. 四入口**不共享**接口；修复须双端同步。  
4. 浏览器同屏验收仍 `NOT VERIFIED`，但不阻塞「代码+库」已坐实的 P1 判定。

等待 ChatGPT / 业务审核后再进入开发轮次；**本轮停止，不自动修改代码。**

---

### 结论标记索引

| 标记 | 含义 |
|---|---|
| `CODE VERIFIED` | 已对照当前仓库源码 |
| `DB READ VERIFIED` | 已对本地 `crmneimao` 只读查询 |
| `DESIGN INFERENCE` | 基于设计/口径推理，未用浏览器或完整数值闭环证明 |
| `NOT VERIFIED` | 证据不足（多为浏览器或生产环境） |
