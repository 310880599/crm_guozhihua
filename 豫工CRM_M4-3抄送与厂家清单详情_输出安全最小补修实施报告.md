# 豫工CRM M4-3 抄送与厂家清单详情 输出安全最小补修实施报告

本轮仅处理抄送详情、厂家清单详情两个模板的 HTML 输出安全。未提交、未推送、未部署。完成后停在待本地验收。

---

## 1. 确认的问题及位置

工作区核对：

| 项 | 实际值 |
|---|---|
| 工作区 | `F:/phpstudy_pro/WWW/guoneizuixinone/final-version-of-crm` |
| 分支 | `master` |
| HEAD | `faaa71bfb1b18652da50dac0b429e9b090b98427` |
| 最近提交 | `faaa71b 内贸CRM：完成管理员受控取消及履约路径探测补修，本地初步验收通过` |

原有未提交改动全部保留，未回退、未覆盖、未清理。

问题已核实，位置如下：

1. `application/admin/view/ship/cc_detail.html`  
   把申请编号、客户、收货人、电话、地址、产品名称、规格、厂家名称、状态、抄送角色、数量、金额等业务文本直接拼进 HTML 字符串，再分别通过 `$('#cc-header').html(html)`、`$('#cc-items').html(t)`、`$('#cc-bills').html(bhtml)` 插入页面。厂家清单链接把 `b.id`、`b.bill_no` 直接拼进 `href` 和链接文本。

2. `application/admin/view/ship/factory_bill_detail.html`  
   同样把清单编号、申请编号、厂家、状态、收货人、电话、地址、产品名称、规格、数量、采购金额等直接拼进 HTML 字符串，再通过 `$('#bill-header').html(html)`、`$('#bill-items').html(t)` 插入页面。

电话脱敏、控制器 `JSON_HEX_TAG | JSON_HEX_APOS | JSON_HEX_QUOT | JSON_HEX_AMP` 只保护 JSON 嵌入脚本阶段。脚本取出字符串后再交给 `.html()`，浏览器仍会把业务文本中的标签和事件属性当作页面结构解析。

本轮未扩大到全站。直接相关页面核对结果：

- `application/admin/view/ship/apply_detail.html` 已使用 `escapeHtml()`，厂家清单编号也已转义。
- `application/admin/view/ship/my_cc.html`、`application/admin/view/ship/factory_bill_list.html` 列表字段由 Layui table 渲染；操作列把 `apply_id` / `id` 拼进 `href`。本轮按范围控制未改这两个列表页。

---

## 2. 实际修改文件

本轮实际修改或新增：

- `application/admin/view/ship/cc_detail.html`
- `application/admin/view/ship/factory_bill_detail.html`
- `tests/shipping_cc_bill_detail_output_safe_test.php`（ThinkPHP 模板编译与生成 PHP 语法检查）
- `豫工CRM_M4-3抄送与厂家清单详情_输出安全最小补修实施报告.md`

未修改数据库结构、Service 返回值、快照 JSON、`payload_hash`、审批/确认/补齐/冻结/取消逻辑、菜单、配置、主说明书和历史报告。

---

## 3. 文本和链接分别如何安全输出

### 3.1 业务文本

两个模板都改为安全 DOM 构造：

- 段落用 `document.createElement('p')`，业务值用 `document.createTextNode(...)` 写入。
- 表格单元格用 `textContent` 写入。
- 空容器先 `textContent = ''`，再挂载节点。
- 固定标题、表格、按钮结构保持不变。
- 未删除正常文本中的特殊字符，未做标签剥离，未对文本做 HTML 实体二次编码。

覆盖字段：

- 抄送详情：申请编号、轮次、状态、冻结提示、客户、收货人、电话、地址、抄送角色、已读、行号、产品、规格、数量、厂家、采购/销售单价与金额、清单编号、清单厂家、清单状态。
- 厂家清单详情：清单编号、申请编号、轮次、厂家、状态、收货人、电话、地址、采购合计、行号、产品、规格、数量、采购单价、采购金额。

提示条原本已使用 `.text()`，继续保持。

### 3.2 厂家清单链接

仅抄送详情页生成厂家清单跳转：

- 路由仍使用现有 `{:url('Ship/factoryBillDetail')}`。
- ID 仅接受正整数；`0`、负数、非纯数字、注入串都不生成 `<a>`。
- 有效 ID 通过 `setAttribute('href', billDetailBase + '?id=' + encodeURIComponent(String(billId)))` 设置。
- 链接名称用 `textContent` 写入清单编号。
- 无效 ID 仍显示清单编号、厂家、状态纯文本，不生成可点击跳转。

---

## 4. 验证方法、结果和未测项

### 4.1 已执行

1. ThinkPHP 真实模板编译：`php tests/shipping_cc_bill_detail_output_safe_test.php`，`PASS=21 FAIL=0`。
2. 生成编译缓存 PHP 语法检查：`php -l` 通过。
3. 既有 `php tests/shipping_apply_cc_bill_test.php`：`PASS=63 FAIL=0 SKIP=1`（未设置隔离库端口，DB 集成跳过）。该测试覆盖 `cc_detail`、`factory_bill_detail` 真实引擎渲染。
4. 浏览器内存数据验证：用上述编译结果生成带 `JSON_HEX_*` 的页面，经本地静态服务打开，核对真实渲染后的 DOM。未写入业务库。

浏览器核对结果：

| 项 | 结果 |
|---|---|
| 普通中文、数字、空值 | 抄送详情显示 `FH2026001`、`郑州客户`、`液压泵`；空电话、空地址、空规格保持为空；空清单显示“暂无厂家清单” |
| `< > & " '` | 客户、状态、规格等按原文显示，页面未出现 `&amp;` 二次编码 |
| `<b>测试文本</b>` | 申请编号、收货人、产品名称、清单编号均显示完整字面文本；`#cc-header/#cc-items/#cc-bills` 及厂家清单详情页均无 `b` 元素 |
| 事件属性样例 `<img src="data:," onerror="window.__xssMarker=1">` | 地址、厂家名称按原文显示；页面无 `img`、无 `onerror` 节点；`window.__xssMarker` 保持 `0` |
| 产品 / 规格 / 厂家 / 地址 | 两个详情页均分别核过，表格仍为 1 行，列结构未被拆坏 |
| 清单链接 | 有效 ID `12` 生成 `/admin/ship/factorybilldetail.html?id=12`，点击后进入该地址；`0`、`-3`、`1;alert(1)` 不生成 `<a>` |
| 采购权限 | 抄送详情 `can_view_purchase=0` 时无采购列；`=1` 时显示 `10.00/30.00`。厂家清单详情无采购字段时不显示采购合计和采购列 |
| 已读与 `result_uncertain` | 打开页面未自动已读；标记已读按钮仅在可标记且未读时显示；连续点击只发出 1 次 POST；`result_uncertain` 提示“已读结果待确认，请刷新后核验，勿重复操作”后刷新；失败分支提示“请求结果未能确认，请刷新核对，勿重复提交”后刷新 |
| 电话脱敏 | 内存样例中的 `138****0001`、`139****0002` 原样显示 |

### 4.2 未测项

- 未登录后台打开真实业务库中的抄送详情 / 厂家清单详情页。本地站点对未登录请求返回登录页；浏览器直接访问 `guoneizuixinone.hnyugong.com` 出现空响应，带 Host 的本机请求可到登录页。
- 未在真实业务数据上点击厂家清单链接进入已登录后的清单详情。
- 未跑隔离库集成与并发（既有测试因未设置 `CRM_SHIP_ISO_PORT` 跳过）。
- 未对 `my_cc.html`、`factory_bill_list.html` 做本轮输出安全改造。

静态检索 `.text()` 或函数名未作为通过依据。

---

## 5. 权限、脱敏、已读及不确定结果处理是否保持

| 行为 | 保持情况 |
|---|---|
| 页面布局和字段含义 | 保持原段落、表格列、提示文案 |
| 采购 / 销售金额查看权限 | 抄送详情仍按 `can_view_purchase` / `can_view_sales` 决定是否输出列；厂家清单详情仍按返回数据中是否带采购字段决定 |
| 电话脱敏 | 模板继续显示服务端已脱敏的 `receiver_phone`，本轮未改脱敏逻辑 |
| 厂家清单详情跳转 | 有效正整数 ID 仍跳转现有厂家清单详情路由 |
| 手动标记已读 | 按钮仍在 `can_mark_read==1 && is_read!=1` 且具备 CSRF、已读地址时显示；打开页面不自动已读 |
| 首次已读时间 | 原详情页未展示首次已读时间字段，本轮未新增 |
| 提交防重复 | 点击后 `readSubmitting` 仍阻止重复提交 |
| `result_uncertain` | 仍提示、刷新，且不确定结果分支不把 `readSubmitting` 置回可重试 |
| 存储数据 | 未改库、未清洗历史数据、未改 Service 输出转义 |

---

## 6. `git diff --check` 和最终 git status

`git diff --check`：无输出，退出码 0。  
两个新模板和本轮新增测试文件未跟踪，已另行检查行尾空白，未发现尾随空格。

最终 `git status --porcelain=v1`：

```
 M application/admin/controller/Ship.php
 M application/admin/service/ShippingApplyRoundSnapshotService.php
 M application/admin/service/ShippingApplyService.php
 M application/admin/view/ship/all_ship.html
 M application/admin/view/ship/apply_detail.html
 M application/admin/view/ship/my_ship.html
 M tests/shipping_apply_cancel_test.php
 M tests/shipping_apply_freeze_test.php
 M tests/shipping_apply_recycle_test.php
 M tests/shipping_order_recycle_linkage_test.php
 M 豫工CRM_发货管理V2_开发执行与验收说明书.md
?? application/admin/service/ShippingCcService.php
?? application/admin/service/ShippingFactoryBillService.php
?? application/admin/view/ship/cc_detail.html
?? application/admin/view/ship/factory_bill_detail.html
?? application/admin/view/ship/factory_bill_list.html
?? application/admin/view/ship/my_cc.html
?? docs/豫工CRM_发货管理V2_受控取消与路径探测补修成果同步说明.md
?? tests/shipping_apply_cc_bill_test.php
?? tests/shipping_cc_bill_detail_output_safe_test.php
?? 豫工CRM_M4-3抄送与厂家清单_四类边界问题补修实施报告.md
?? 豫工CRM_M4-3抄送与厂家清单详情_输出安全最小补修实施报告.md
?? 豫工CRM_M4-3补充确认并发当前读与锁后复核_最小补修实施报告.md
?? 豫工CRM_发货管理V2_M4-3抄送落库与厂家清单生成_第一阶段只读分析报告.md
?? 豫工CRM_发货管理V2_M4-3抄送落库与厂家清单生成_第二阶段实施报告.md
```

分支仍为 `master`，HEAD 仍为 `faaa71bfb1b18652da50dac0b429e9b090b98427`。未执行 `git add` / `commit` / `push`。

---

## 7. 本地人工验收步骤

1. 登录后台，打开一条含中文客户、收货人、地址、产品、规格、厂家的抄送详情。确认字段、布局、电话脱敏与改前一致。
2. 准备或选用业务文本含 `<b>测试文本</b>`、`< > & " '` 的申请。打开抄送详情，确认这些字符按原文显示，页面没有把 `<b>` 渲染成加粗，也没有插入可执行节点。
3. 分别查看产品名称、规格、厂家名称、地址，确认表格列不错位。
4. 用无采购查看权限的抄送人打开详情，确认没有采购单价/金额；再用有权限账号确认金额正常显示。厂家清单详情同样核一次采购合计。
5. 在抄送详情点击有效厂家清单编号，确认进入对应清单详情。不要用改过的无效 ID 链接做跳转验收。
6. 打开未读抄送详情，确认不会自动已读。点击“标记已读”，确认只提交一次；若出现结果待确认提示，按提示刷新，不要连续重复提交。
7. 打开厂家清单详情，确认“已生成，未下发”提示仍在，业务文本中的特殊字符按原文显示。

当前状态：待本地验收。未提交、未推送、未部署。
