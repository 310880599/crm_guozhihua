<?php

namespace app\admin\controller;

use think\Db;
use think\facade\Request;
use think\Queue; 
use think\facade\Session;
use app\admin\model\Admin;
use app\admin\service\OperatorInquiryScopeService;
use PhpOffice\PhpSpreadsheet\IOFactory;

class Products extends Common
{
    public function index()
    {
        if (request()->isPost()) {
            return $this->productSearch();
        }
        $category_list = $this->getActiveCategoryList();
        $this->assign('category_list', $category_list);
        return $this->fetch();
    }
    public function productSearch()
    {
        $current_admin = Admin::getMyInfo();
        $product_name = Request::param('product_name');
        $pageSize = Request::param('limit', 10);
        $page = Request::param('page', 1);
        $query = Db::name('crm_products p')->leftJoin('crm_product_category c', 'p.category_id = c.id');
        if (!empty($product_name)) {
            $query->where('p.product_name', 'like', '%' . $product_name . '%');
        }
        $category_id = Request::param('category_id');
        if (!empty($category_id)) {
            $query->where('p.category_id', $category_id);
        }
        // soft delete by is_deleted: 只显示正常状态的产品（is_deleted = 0）
        $list = $query->field('p.*, c.category_name')
            ->where([$this->getOrgWhere($current_admin['org'], 'p')])
            ->where('p.is_deleted', '=', 0)
            ->where('c.is_deleted', '=', 0)
            ->order('p.id desc')
            ->paginate([
                'list_rows' => $pageSize,
                'page' => $page
            ])->toArray();
        return json([
            'code'  => 0,
            'msg'   => '获取成功!',
            'data'  => $list['data'],
            'count' => $list['total'],
            'rel'   => 1
        ]);
    }

    public function add()
    {
        if (request()->isPost()) {
            //新增商品
            $product_name = Request::param('product_name');
            $category_id = (int)Request::param('category_id');

            if (empty($product_name)) {
                return $this->result([], 500, '商品名称不能为空');
            }
            
            $current_admin = Admin::getMyInfo();
            if (!$this->isActiveCategoryInOrg($category_id, $current_admin['org'])) {
                return $this->result([], 500, '供应商不存在或已删除，请重新选择供应商');
            }

            // soft delete by is_deleted: 检查是否存在相同名称且正常的产品（is_deleted = 0）
            $product = Db::name('crm_products')
                ->where('product_name', $product_name)
                ->where('category_id', $category_id)
                ->where([$this->getOrgWhere($current_admin['org'])])
                ->where('is_deleted', 0)
                ->find();
            if (!$product) {
                $data['org'] = $current_admin['org'];
                $data['product_name'] = $product_name;
                $data['category_id'] = $category_id;
                $data['is_deleted'] = 0; // 明确设置为正常状态
                $data['add_time'] = time();
                $data['edit_time'] = time();
                $data['submit_person'] = $current_admin['username'];
                $res = Db::name('crm_products')->insert($data);
                return $this->result([], 200, '操作成功');
            } else {
                return $this->result([], 500, '商品已存在');
            }
        }
        $category_rows = $this->getActiveCategoryList();
        $category_list = array_map(function ($row) {
            return [
                'id'   => (int)$row['id'],
                'name' => (string)$row['category_name'],
            ];
        }, $category_rows);
        $category_list = json_encode($category_list, JSON_UNESCAPED_UNICODE);
        $this->assign('category_list', $category_list);
        return $this->fetch();
    }


    public function edit()
    {
        $id = Request::param('id');
        if (empty($id)) {
            return $this->result([], 500, '参数错误');
        }
        $result = Db::name('crm_products')->where('id', $id)->find();
        if (empty($result)) {
            return $this->result([], 500, '参数错误');
        }

        // soft delete by is_deleted: 如果该产品已删除，不允许编辑
        if (isset($result['is_deleted']) && $result['is_deleted'] == 1) {
            return $this->result([], 500, '产品已删除/不可编辑');
        }

        // 权限判定
        $current_admin = Admin::getMyInfo();
        $isSuper = (session('aid') == 1) || ($current_admin['username'] === 'admin') || ($current_admin['group_id'] == 13);

        if (request()->isPost()) {
            $product_name = Request::param('product_name');
            $category_id  = (int)Request::param('category_id');

            if (empty($product_name)) {
                return $this->result([], 500, '商品名称不能为空');
            }
            if (!$this->isActiveCategoryInOrg($category_id, $current_admin['org'])) {
                return $this->result([], 500, '供应商不存在或已删除，请重新选择供应商');
            }

            // soft delete by is_deleted: 同组织 + 同供应商 下产品名不可重复（排除当前ID和已删除的记录）
            $exists = Db::name('crm_products')
                ->where('product_name', $product_name)
                ->where('category_id', '=', $category_id)
                ->where([$this->getOrgWhere($current_admin['org'])])
                ->where('id', '<>', $id)
                ->where('is_deleted', '=', 0) // 只检查正常状态的产品
                ->find();
            if ($exists) {
                return $this->result([], 500, '商品已存在');
            }

            $current_time = time();

            // 非超管：限制只能修改自己提交的记录
            $updateQuery = Db::name('crm_products')->where('id', $id);
            if (!$isSuper) {
                $updateQuery->where('submit_person', $current_admin['username']);
            }

            $aff = $updateQuery->update([
                'product_name' => $product_name,
                'category_id'  => $category_id,
                'edit_time'    => $current_time
            ]);

            if ($aff) {
                return $this->result([], 200, '操作成功');
            } else {
                // 可能是无权限或未变更
                if (!$isSuper && $result['submit_person'] !== $current_admin['username']) {
                    return $this->result([], 500, '无权限操作他人记录');
                }
                return $this->result([], 500, '操作失败');
            }
        }

        // GET：非超管禁止打开他人记录编辑页
        if (!$isSuper && ($result['submit_person'] ?? '') !== ($current_admin['username'] ?? '')) {
            return $this->error('无权限编辑他人记录');
        }

        // 非提交：准备下拉数据为 {id,name} + 默认ID
        $defaultCategoryId = (int)$result['category_id'];
        $category_rows = $this->getActiveCategoryList();
        $category_list = array_map(function ($row) {
            return [
                'id'   => (int)$row['id'],
                'name' => (string)$row['category_name'],
            ];
        }, $category_rows);
        $category_list = json_encode($category_list, JSON_UNESCAPED_UNICODE);
        $this->assign('category_list', $category_list);
        $this->assign('default_category_id', $defaultCategoryId);
        $this->assign('result', $result);
        return $this->fetch();
    }

    // 仅获取当前组织下未删除的供应商（产品分类）
    private function getActiveCategoryList()
    {
        $current_admin = Admin::getMyInfo();
        return Db::name('crm_product_category')
            ->where([$this->getOrgWhere($current_admin['org'])])
            ->where('is_deleted', 0)
            ->order('id desc')
            ->select();
    }

    // 校验供应商是否存在、未删除且属于当前组织
    private function isActiveCategoryInOrg($categoryId, $org)
    {
        $categoryId = (int)$categoryId;
        if ($categoryId <= 0) {
            return false;
        }
        $row = Db::name('crm_product_category')
            ->where('id', $categoryId)
            ->where([$this->getOrgWhere($org)])
            ->where('is_deleted', 0)
            ->find();
        return !empty($row);
    }

    public function del()
    {
        $id = (int)Request::param('id');
        if (empty($id)) {
            return $this->result([], 500, '参数错误');
        }

        $current_admin = Admin::getMyInfo();
        $isSuper = (session('aid') == 1) || (($current_admin['username'] ?? '') === 'admin') || ($current_admin['group_id'] == 13);

        $query = Db::name('crm_products')
            ->where('id', $id)
            ->where('is_deleted', 0);
        if (!$isSuper) {
            $query->where('submit_person', $current_admin['username']);
        }

        $row = $query->field('id,product_name,submit_person,is_deleted')->find();
        if (empty($row)) {
            return $this->result([], 500, '无权限或记录不存在');
        }

        $aff = Db::name('crm_products')
            ->where('id', $id)
            ->where('is_deleted', 0)
            ->update([
                'product_name' => $row['product_name'] . '_DEL_' . $id,
                'is_deleted' => 1,
                'deleted_time' => date('Y-m-d H:i:s'),
                'deleted_by' => session('aid'),
                'edit_time' => time()
            ]);
        if ($aff === 1) {
            return $this->result([], 200, '删除成功');
        }
        return $this->result([], 500, '无权限或记录不存在');
    }


    // 批量删除
    public function batchDel()
    {
        if (!request()->isPost()) {
            return json(['code' => -200, 'msg' => '非法请求']);
        }
        $ids = input('post.ids/a', []);
        if (empty($ids)) {
            return json(['code' => -200, 'msg' => '未选择任何记录']);
        }

        $current_admin = Admin::getMyInfo();
        $isSuper = (session('aid') == 1) || (($current_admin['username'] ?? '') === 'admin') || ($current_admin['group_id'] == 13);

        // soft delete by is_deleted: 使用事务保证数据一致性
        Db::startTrans();
        try {
            $baseQuery = Db::name('crm_products')
                ->whereIn('id', $ids)
                ->where('is_deleted', 0);
            if (!$isSuper) {
                $baseQuery->where('submit_person', $current_admin['username']);
            }

            $products = $baseQuery->field('id,product_name')->select();
            if (empty($products)) {
                Db::rollback();
                return json(['code' => -200, 'msg' => '无可删除的记录（仅能删除本人提交的记录）']);
            }

            $delCount = 0;
            foreach ($products as $product) {
                $aff = Db::name('crm_products')
                    ->where('id', $product['id'])
                    ->where('is_deleted', 0)
                    ->update([
                        'product_name' => $product['product_name'] . '_DEL_' . $product['id'],
                        'is_deleted' => 1,
                        'deleted_time' => date('Y-m-d H:i:s'),
                        'deleted_by' => session('aid'),
                        'edit_time' => time()
                    ]);
                if ($aff === false) {
                    throw new \Exception('删除产品失败，产品ID：' . $product['id']);
                }
                if ($aff > 0) {
                    $delCount += $aff;
                }
            }

            $skipped = count($ids) - $delCount;
            Db::commit();

            $msg = '删除成功：' . $delCount . ' 条';
            if ($skipped > 0) {
                $msg .= '，跳过(无权限/不存在)：' . $skipped . ' 条';
            }
            return json(['code' => 0, 'msg' => $msg, 'data' => ['count' => $delCount, 'skipped' => $skipped]]);
        } catch (\Throwable $e) {
            Db::rollback();
            return json(['code' => -200, 'msg' => '删除异常：' . $e->getMessage()]);
        }
    }



    // 导入页（弹窗）
    public function import()
    {
        return $this->fetch();  // 渲染 view/products/import.html
    }


    // 执行导入
    public function importDo()
    {
        if (!request()->isPost()) {
            return json(['code' => -200, 'msg' => '非法请求']);
        }

        $file = request()->file('file');
        if (!$file) {
            return json(['code' => -200, 'msg' => '请上传Excel或CSV文件']);
        }

        // 获取上传临时信息
        $info = $file->getInfo(); // ['name'=>..., 'tmp_name'=>...]
        $tmpPath = $info['tmp_name'];
        $ext = strtolower(pathinfo($info['name'], PATHINFO_EXTENSION));

        // 解析为二维数组 rows：每行是 [产品名称, 供应商名称, 供应商ID(可选), 状态(可选)]
        $rows = [];
        try {
            if ($ext === 'csv') {
                $fp = fopen($tmpPath, 'r');
                if (!$fp) throw new \Exception('CSV文件读取失败');

                // 尝试去除UTF-8 BOM
                $first = fgets($fp);
                if ($first === false) {
                    fclose($fp);
                    throw new \Exception('CSV空文件');
                }
                if (substr($first, 0, 3) === "\xEF\xBB\xBF") $first = substr($first, 3);
                $buffer = $first . stream_get_contents($fp);
                fclose($fp);

                $tmp = tmpfile();
                fwrite($tmp, $buffer);
                fseek($tmp, 0);

                $lineNo = 0;
                while (($data = fgetcsv($tmp)) !== false) {
                    $lineNo++;
                    // 识别并跳过表头（含“产品”或“供应”字样即视为表头）
                    $joined = implode('', $data);
                    if ($lineNo === 1 && (mb_strpos($joined, '产品') !== false || mb_strpos($joined, '供应') !== false)) {
                        continue;
                    }
                    $data = array_pad($data, 4, '');
                    $rows[] = [
                        trim((string)$data[0]), // product_name
                        trim((string)$data[1]), // category_name
                        trim((string)$data[2]), // category_id (optional)
                        trim((string)$data[3]), // status (optional)
                    ];
                }
                fclose($tmp);
            } else {
                // xlsx/xls：存在 PhpSpreadsheet 时使用；否则提示改用 CSV
                if (!class_exists('\PhpOffice\PhpSpreadsheet\IOFactory')) {
                    return json([
                        'code' => -200,
                        'msg' => '服务器未安装 phpoffice/phpspreadsheet，暂不支持 .xlsx/.xls，请使用 CSV 导入或安装依赖后再试'
                    ]);
                }
                $spreadsheet = \PhpOffice\PhpSpreadsheet\IOFactory::load($tmpPath);
                $sheet      = $spreadsheet->getActiveSheet();
                $highestRow = $sheet->getHighestRow();

                // 判断首行是否表头（含“产品”或“供应”）
                $firstRow = [
                    (string)$sheet->getCell('A1')->getValue(),
                    (string)$sheet->getCell('B1')->getValue(),
                    (string)$sheet->getCell('C1')->getValue(),
                    (string)$sheet->getCell('D1')->getValue(),
                ];
                $hasHeader = (mb_strpos(implode('', $firstRow), '产品') !== false) || (mb_strpos(implode('', $firstRow), '供应') !== false);
                $start = $hasHeader ? 2 : 1;

                for ($r = $start; $r <= $highestRow; $r++) {
                    $a = trim((string)$sheet->getCell("A{$r}")->getValue());
                    $b = trim((string)$sheet->getCell("B{$r}")->getValue());
                    $c = trim((string)$sheet->getCell("C{$r}")->getValue());
                    $d = trim((string)$sheet->getCell("D{$r}")->getValue());
                    if ($a === '' && $b === '' && $c === '' && $d === '') continue;
                    $rows[] = [$a, $b, $c, $d];
                }
            }
        } catch (\Throwable $e) {
            return json(['code' => -200, 'msg' => '解析失败：' . $e->getMessage()]);
        }

        if (empty($rows)) {
            return json(['code' => -200, 'msg' => '没有可导入的数据']);
        }

        // 入库
        $now = time();
        $inserted = 0;
        $skippedExist = 0;
        $skippedEmpty = 0;
        $createdCats = 0;
        $seenKeys = []; // 防止同一批次文件内重复

        $current_admin = \app\admin\model\Admin::getMyInfo();
        $org = $current_admin['org'] ?? '';
        $user = $current_admin['username'] ?? '';

        foreach ($rows as $row) {
            list($product_name, $category_name, $category_id_raw, $status_raw) = $row;

            if ($product_name === '' && $category_name === '' && $category_id_raw === '') {
                $skippedEmpty++;
                continue;
            }

            // 解析 category_id：优先C列ID，否则用B列名称在当前组织下查找/创建
            $category_id = 0;
            if ($category_id_raw !== '' && is_numeric($category_id_raw)) {
                $category_id = (int)$category_id_raw;
                if (!$this->isActiveCategoryInOrg($category_id, $org)) {
                    $skippedEmpty++;
                    continue;
                }
            } elseif ($category_name !== '') {
                $cat = \think\Db::name('crm_product_category')
                    ->where('category_name', $category_name)
                    ->where([$this->getOrgWhere($org)])
                    ->where('is_deleted', 0)
                    ->find();

                if (!$cat) {
                    // 自动创建该供应商（分类）
                    $cid = \think\Db::name('crm_product_category')->insertGetId([
                        'category_name' => $category_name,
                        'org'           => $org,
                        'is_deleted'    => 0,
                        'add_time'      => $now,
                        'edit_time'     => $now,
                        'submit_person' => $user,
                    ]);
                    if ($cid) {
                        $category_id = (int)$cid;
                        $createdCats++;
                    }
                } else {
                    $category_id = (int)$cat['id'];
                }
            }

            // 产品名必填
            if ($product_name === '') {
                $skippedEmpty++;
                continue;
            }
            // 仍未拿到供应商ID，跳过
            if ($category_id <= 0) {
                $skippedEmpty++;
                continue;
            }

            // 组合唯一键（同组织+同供应商+同产品名 视为同一条）
            $key = md5($org . '|' . $category_id . '|' . $product_name);
            if (isset($seenKeys[$key])) {
                $skippedExist++;
                continue;
            }

            // soft delete by is_deleted: 检查是否存在正常的相同产品（is_deleted = 0）
            $exists = \think\Db::name('crm_products')
                ->where('product_name', $product_name)
                ->where('category_id', $category_id)
                ->where([$this->getOrgWhere($org)])
                ->where('is_deleted', 0)
                ->find();
            if ($exists) {
                $skippedExist++;
                continue;
            }

            // soft delete by is_deleted: 插入新记录，显式写 is_deleted=0
            $ok = \think\Db::name('crm_products')->insert([
                'product_name'  => $product_name,
                'org'           => $org,
                'category_id'   => $category_id,
                'is_deleted'    => 0,
                'add_time'      => $now,
                'edit_time'     => $now,
                'submit_person' => $user,
            ]);
            if ($ok) {
                $inserted++;
                $seenKeys[$key] = 1;
            }
        }

        return json([
            'code' => 0,
            'msg' => '导入完成',
            'data' => [
                'inserted' => $inserted,
                'skipped_exist' => $skippedExist,
                'skipped_empty' => $skippedEmpty,
                'created_cats' => $createdCats,
            ],
        ]);
    }





    // 下载导入模板（CSV）
    public function tpl()
    {
        $filename = '产品导入模板_' . date('Ymd_His') . '.csv';

        $csvLine = function (array $cols) {
            $safe = array_map(function ($v) {
                $v = (string)$v;
                $v = str_replace('"', '""', $v);
                return '"' . $v . '"';
            }, $cols);
            return implode(',', $safe) . "\r\n";
        };

        // 表头：A=产品名称 B=供应商(分类名称) C=供应商ID(可选) D=状态(0/1，可选)
        $header = ['产品名称', '供应商(分类名称)', '供应商ID(可选)', '状态(0或1，可选)'];
        $examples = [
            ['喷播机7', '喷播机供应商', '', '0'],
            ['A产品', 'A厂家', '', '0'],
            // 也可直接给出ID，名称留空（推荐更精准）
            ['B产品', '', '23', '1'],
        ];

        if (function_exists('ob_get_level')) {
            while (ob_get_level() > 0) {
                ob_end_clean();
            }
        }
        header('Content-Type: text/csv; charset=UTF-8');
        header('Content-Disposition: attachment; filename="' . $filename . '"');
        header('Pragma: no-cache');
        header('Expires: 0');
        header('Cache-Control: must-revalidate, post-check=0, pre-check=0');

        echo "\xEF\xBB\xBF"; // BOM
        echo $csvLine($header);
        foreach ($examples as $row) echo $csvLine($row);
        exit;
    }



    public function main()
    {
        $trustedAdmin = $this->loadTrustedProductAnalysisAdmin();
        if ($trustedAdmin === null || !$this->hasProductAnalysisAccess($trustedAdmin)) {
            if (request()->isPost() || request()->isAjax()) {
                return json(['code' => 403, 'msg' => '无权访问产品分析'], 403);
            }
            return response('无权访问产品分析', 403);
        }

        $trustedOrg = (string)($trustedAdmin['org'] ?? '');
        $data['org'] = trim($trustedOrg, $this->org_fgx);
        if (request()->isPost()) {
            $keyword  = Request::param('keyword') ?? [];
            $timebucket = !empty($keyword['timebucket']) ? $keyword['timebucket'] : ($keyword['at_time'] ?? '');
            $operatorScope = $this->resolveProductAnalysisOperatorScope($trustedAdmin);

            // 询盘产品排行
            $oper_prod = $this->getOperProdData($trustedOrg, $timebucket, $operatorScope);

            // 销售产品排行（优先 crm_order_item 明细，异常数量/无明细历史订单单独统计不折算为 1）
            $orderProdPack = $this->getOrderProdDataWithMeta($trustedOrg, $timebucket, $operatorScope);

            $data['product_data']['oper_prod'] = $oper_prod;
            $data['product_data']['order_prod'] = $orderProdPack['items'];
            $data['product_data']['order_prod_meta'] = $orderProdPack['meta'];
            $data['product_data'] = array_merge($data['product_data'], $this->buildProductCategoryCount($trustedOrg, $timebucket, $operatorScope));
            $data['product_data'] = array_merge($data['product_data'], $this->buildProductCountryCount($trustedOrg, $timebucket, $operatorScope));
            $this->assign('data', $data);
            return $this->fetch('main_content');
        }
        $this->assign('data', $data);
        return $this->fetch();
    }

    /**
     * 仅基于服务端可信登录态（session aid）实时从数据库读取启用中的管理员信息。
     * 无效身份、查无此人或已停用账号一律返回 null（fail-closed）。
     */
    private function loadTrustedProductAnalysisAdmin(?array $currentAdmin = null): ?array
    {
        $sessionAid = (int)session('aid');
        if ($sessionAid <= 0) {
            return null;
        }
        $adminInfo = Db::table('admin')->where('admin_id', $sessionAid)->find();
        if (!is_array($adminInfo) || empty($adminInfo)) {
            return null;
        }
        if ((int)($adminInfo['is_open'] ?? 0) !== 1) {
            return null;
        }
        // 若调用方传入了 $currentAdmin，仅当其 admin_id 与当前 session 可信身份一致时才认可（防止参数篡改）
        if ($currentAdmin !== null && isset($currentAdmin['admin_id']) && (int)$currentAdmin['admin_id'] !== $sessionAid) {
            return null;
        }
        return $adminInfo;
    }

    /**
     * 判断可信管理员是否拥有「产品分析」页面及统计数据访问权限。
     * 依据实时数据库角色与 auth_group.rules 菜单授权判定，避免因 auth_rule.href 带 /admin/ 前缀绕过 Common::initialize()。
     */
    private function hasProductAnalysisAccess(?array $adminInfo): bool
    {
        if (!is_array($adminInfo) || empty($adminInfo)) {
            return false;
        }
        if ((int)($adminInfo['is_open'] ?? 0) !== 1) {
            return false;
        }

        $adminId = (int)($adminInfo['admin_id'] ?? 0);
        $groupId = (int)($adminInfo['group_id'] ?? 0);
        $username = trim((string)($adminInfo['username'] ?? ''));

        // 超级管理员与产品总监拥有合法全局查看权限
        if ($adminId === 1 || $groupId === 1 || $username === 'admin' || $groupId === (int)$this->pdgid) {
            return true;
        }

        if ($groupId <= 0) {
            return false;
        }

        $ruleIds = Db::table('auth_rule')
            ->whereRaw("LOWER(TRIM(LEADING '/' FROM href)) IN ('admin/products/main', 'products/main')")
            ->column('id');
        if (empty($ruleIds)) {
            return false;
        }

        $groupRulesRaw = (string)Db::table('auth_group')->where('group_id', $groupId)->value('rules');
        if (trim($groupRulesRaw) === '') {
            return false;
        }
        $groupRuleSet = [];
        foreach (explode(',', $groupRulesRaw) as $rid) {
            $ridInt = (int)trim($rid);
            if ($ridInt > 0) {
                $groupRuleSet[$ridInt] = true;
            }
        }
        foreach ($ruleIds as $rid) {
            if (isset($groupRuleSet[(int)$rid])) {
                return true;
            }
        }
        return false;
    }

    /**
     * 构建 fail-closed 拒绝态运营范围。
     */
    private function buildDeniedProductAnalysisScope(): array
    {
        return [
            'mode' => 'empty',
            'inquiry_id' => 0,
            'port_ids' => [],
            'is_c_end_manager' => false,
            'denied' => true,
        ];
    }

    /**
     * 检测当前是否为外部直接 HTTP 访问内部产品统计方法（productCategoryCount / productCountryCount）。
     */
    private function isDirectHttpAccessToInternalProductStats(): bool
    {
        $ctrl = strtolower((string)Request::controller());
        $act = strtolower((string)Request::action());
        return $ctrl === 'products' && in_array($act, ['productcategorycount', 'productcountrycount'], true);
    }

    /**
     * 解析当前登录人在「产品分析」页面的运营数据范围：
     * - 未登录 / 停用账号 / 无产品分析授权的角色：fail-closed 返回空范围（绝不退化为全公司查询）
     * - 超级管理员、产品总监及其他经后台菜单明确授权的非运营角色：返回 null（合法全局历史统计）
     * - 已授权的运营人员（group_id = yygid）：复用 OperatorInquiryScopeService（含刘彪 317 整 C 端特例，普通运营空端口 fail-closed）
     *
     * @param array|null $currentAdmin
     * @return array|null
     */
    private function resolveProductAnalysisOperatorScope(?array $currentAdmin = null): ?array
    {
        $adminInfo = $this->loadTrustedProductAnalysisAdmin($currentAdmin);
        if ($adminInfo === null || !$this->hasProductAnalysisAccess($adminInfo)) {
            return $this->buildDeniedProductAnalysisScope();
        }

        $adminId = (int)($adminInfo['admin_id'] ?? 0);
        $groupId = (int)($adminInfo['group_id'] ?? 0);
        $username = trim((string)($adminInfo['username'] ?? ''));
        $isSuper = ($adminId === 1) || ($groupId === 1) || ($username === 'admin');
        if ($isSuper || $groupId === (int)$this->pdgid) {
            return null;
        }

        if ($groupId === (int)$this->yygid) {
            return OperatorInquiryScopeService::resolveScope($adminInfo);
        }

        // 其他经 auth_group.rules 明确授予产品分析菜单权限的角色，允许合法查看
        return null;
    }

    /**
     * 将运营范围施加到产品分析的 crm_leads 查询（仅运营角色生效；全局视角不加活跃端口白名单）。
     */
    private function applyProductAnalysisLeadsScope($query, ?array $operatorScope, string $bindPrefix)
    {
        if ($operatorScope === null) {
            return $query;
        }
        return OperatorInquiryScopeService::applyScopeToQuery($query, $operatorScope, 'l', $bindPrefix);
    }

    /**
     * 将运营范围施加到产品分析的 crm_client_order 查询（安全参数绑定，不限制 crm_inquiry/port status=0）。
     */
    private function applyProductAnalysisOrderScope($query, ?array $operatorScope)
    {
        if ($operatorScope === null) {
            return $query;
        }
        $mode = (string)($operatorScope['mode'] ?? 'empty');
        if ($mode === 'empty') {
            $query->whereRaw('1 = 0');
            return $query;
        }

        $inquiryId = (int)($operatorScope['inquiry_id'] ?? 0);
        if ($inquiryId <= 0) {
            $query->whereRaw('1 = 0');
            return $query;
        }

        $inquiryName = trim((string)Db::table('crm_inquiry')->where('id', '=', $inquiryId)->value('inquiry_name'));
        if ($inquiryName === '') {
            $query->whereRaw('1 = 0');
            return $query;
        }

        if ($mode === 'whole_channel') {
            // 刘彪 C 端整渠道特例：仅限定渠道名称，不限 source_port（含已分配、未分配及空端口）
            $query->where('o.source', '=', $inquiryName);
            return $query;
        }

        if ($mode === 'channel_ports') {
            $portIds = isset($operatorScope['port_ids']) && is_array($operatorScope['port_ids']) ? $operatorScope['port_ids'] : [];
            $cleanPortIds = [];
            foreach ($portIds as $pid) {
                $pidInt = (int)$pid;
                if ($pidInt > 0) {
                    $cleanPortIds[$pidInt] = $pidInt;
                }
            }
            if (empty($cleanPortIds)) {
                $query->whereRaw('1 = 0');
                return $query;
            }
            $portNames = Db::table('crm_inquiry_port')
                ->where('inquiry_id', '=', $inquiryId)
                ->where('id', 'in', array_values($cleanPortIds))
                ->column('port_name');
            $cleanPortNames = [];
            foreach ((array)$portNames as $pn) {
                $pn = trim((string)$pn);
                if ($pn !== '') {
                    $cleanPortNames[$pn] = $pn;
                }
            }
            if (empty($cleanPortNames)) {
                $query->whereRaw('1 = 0');
                return $query;
            }
            $query->where('o.source', '=', $inquiryName)
                ->where('o.source_port', 'in', array_values($cleanPortNames));
            return $query;
        }

        $query->whereRaw('1 = 0');
        return $query;
    }

    /**
     * 规范化产品数量显示（整数返回 int，小数保留两位）。
     */
    private function normalizeProductQty($qty)
    {
        $f = (float)$qty;
        if (abs($f - round($f)) < 0.00001) {
            return (int)round($f);
        }
        return round($f, 2);
    }

    /**
     * 构建历史无明细订单的确定性产品名 -> 唯一厂家名映射（同名多厂家不强行归属，防止重复放大）。
     *
     * @return array<string, string>
     */
    private function buildUniqueProductNameToCategoryMap(): array
    {
        $rows = Db::table('crm_products')
            ->alias('p')
            ->leftJoin('crm_product_category c', 'p.category_id = c.id')
            ->field('p.product_name, c.category_name')
            ->select();
        $candidates = [];
        foreach ((array)$rows as $row) {
            $pname = trim((string)($row['product_name'] ?? ''));
            $cname = trim((string)($row['category_name'] ?? ''));
            if ($pname === '' || $cname === '') {
                continue;
            }
            $candidates[$pname][$cname] = true;
        }
        $uniqueMap = [];
        foreach ($candidates as $pname => $catSet) {
            if (count($catSet) === 1) {
                $uniqueMap[$pname] = (string)array_key_first($catSet);
            }
        }
        return $uniqueMap;
    }

    /**
     * 组合订单地区展示名称（保持原 province + city 优先，其次 country 口径）。
     */
    private function formatOrderRegionDisplay($province, $city, $country): string
    {
        $province = trim((string)($province ?? ''));
        $city = trim((string)($city ?? ''));
        $country = trim((string)($country ?? ''));
        if ($province !== '' && $city !== '') {
            return $province . ' ' . $city;
        }
        if ($country !== '') {
            return $country;
        }
        return '';
    }

    // 获取询盘产品排行数据
    private function getOperProdData($org, $timebucket, ?array $operatorScope = null)
    {
        $l_where = [['l.status', '=', 1]];
        if (!empty($timebucket)) {
            $l_where[] = $this->getClientimeWhere($timebucket, 'l');
        }

        // 不在 LEFT JOIN 后加 WHERE p.is_deleted = 0，保留历史已软删除产品的询盘统计
        $query = Db::table('crm_leads')
            ->alias('l')
            ->leftJoin('crm_products p', 'l.product_name = p.id')
            ->where($l_where)
            ->where('l.product_name', '<>', '')
            ->whereNotNull('l.product_name');

        $this->applyProductAnalysisLeadsScope($query, $operatorScope, 'prod_oper_rank');

        $prodNameExpr = "IFNULL(NULLIF(TRIM(p.product_name), ''), TRIM(l.product_name))";
        $result = $query->group($prodNameExpr)
            ->field($prodNameExpr . ' as product_name, count(l.id) as count')
            ->order('count', 'desc')
            ->select();

        return $result ?: [];
    }

    /**
     * 判断无明细历史订单主表 product_name 是否为包含“等”或多产品分隔符的汇总摘要，
     * 此类文本不得推断为单一真实产品明细。
     */
    private function isLegacyCompositeProductName(string $name): bool
    {
        $name = trim($name);
        if ($name === '') {
            return true;
        }
        if (preg_match('/等(\s*[\d一二三四五六七八九十两]*\s*[件套台种个项批]*)?$/u', $name)) {
            return true;
        }
        if (preg_match('/[、,，;；\+\n\r]/u', $name)) {
            return true;
        }
        return false;
    }

    /**
     * 构建产品销量补充口径元信息（区分已知销量、缺失数量历史订单、0/NULL/负数异常明细）。
     */
    private function buildEmptyOrderQtyMeta(): array
    {
        return [
            'known_qty_total' => 0,
            'missing_qty_order_count' => 0,
            'zero_qty_item_count' => 0,
            'null_qty_item_count' => 0,
            'negative_qty_item_count' => 0,
            'negative_qty_sum' => 0,
            'abnormal_qty_item_count' => 0,
            'legacy_orders' => [],
        ];
    }

    // 获取销售产品排行数据（向后兼容入口：仅返回已知真实产品销量排行数组）
    private function getOrderProdData($org, $timebucket, ?array $operatorScope = null)
    {
        $pack = $this->getOrderProdDataWithMeta($org, $timebucket, $operatorScope);
        return $pack['items'];
    }

    // 获取销售产品排行数据及数量口径元信息（优先 crm_order_item 真实 qty；0/NULL/负数绝不折算为 1；无明细历史订单不计入产品件数）
    private function getOrderProdDataWithMeta($org, $timebucket, ?array $operatorScope = null): array
    {
        $trustedScope = $this->resolveProductAnalysisOperatorScope();
        $o_where = [
            ['o.check_status', '=', 2],
            ['o.is_deleted', '=', 0],
        ];
        if (!empty($timebucket)) {
            $o_where[] = $this->buildTimeWhere($timebucket, 'o.order_time');
        }

        $prodNameExpr = "COALESCE(NULLIF(TRIM(oi.product_name), ''), NULLIF(TRIM(p.product_name), ''), '未识别历史产品')";
        $knownQtyExpr = "SUM(CASE WHEN oi.qty IS NOT NULL AND oi.qty > 0 THEN oi.qty ELSE 0 END)";
        $zeroCntExpr = "SUM(CASE WHEN oi.qty = 0 THEN 1 ELSE 0 END)";
        $nullCntExpr = "SUM(CASE WHEN oi.qty IS NULL THEN 1 ELSE 0 END)";
        $negCntExpr = "SUM(CASE WHEN oi.qty < 0 THEN 1 ELSE 0 END)";
        $negSumExpr = "SUM(CASE WHEN oi.qty < 0 THEN oi.qty ELSE 0 END)";

        // 1) 优先按 crm_order_item 明细统计（按 PK 关联 crm_products，避免同名不同供应商重复放大）
        $queryItems = Db::table('crm_client_order')
            ->alias('o')
            ->join('crm_order_item oi', 'o.id = oi.order_id')
            ->leftJoin('crm_products p', 'oi.product_id = p.id')
            ->where($o_where);
        $this->applyProductAnalysisOrderScope($queryItems, $trustedScope);
        $itemRows = $queryItems
            ->group($prodNameExpr)
            ->field($prodNameExpr . ' as product_name, '
                . $knownQtyExpr . ' as known_qty, '
                . $zeroCntExpr . ' as zero_cnt, '
                . $nullCntExpr . ' as null_cnt, '
                . $negCntExpr . ' as neg_cnt, '
                . $negSumExpr . ' as neg_sum')
            ->select();

        // 2) 无明细历史有效订单：保留有效订单笔数与原始产品名称用于追溯，严禁将 COUNT(o.id) 当作产品销量计入 SUM(qty)
        $queryLegacy = Db::table('crm_client_order')
            ->alias('o')
            ->where($o_where)
            ->whereRaw('NOT EXISTS (SELECT 1 FROM crm_order_item oi2 WHERE oi2.order_id = o.id)');
        $this->applyProductAnalysisOrderScope($queryLegacy, $trustedScope);
        $legacyRows = $queryLegacy
            ->group("TRIM(IFNULL(o.product_name, ''))")
            ->field("TRIM(IFNULL(o.product_name, '')) as raw_product_name, COUNT(o.id) as order_count")
            ->select();

        $meta = $this->buildEmptyOrderQtyMeta();
        $merged = [];
        foreach ((array)$itemRows as $item) {
            $product_name = trim((string)($item['product_name'] ?? ''));
            if ($product_name === '') {
                $product_name = '未识别历史产品';
            }
            $knownQty = (float)($item['known_qty'] ?? 0);
            $zeroCnt = (int)($item['zero_cnt'] ?? 0);
            $nullCnt = (int)($item['null_cnt'] ?? 0);
            $negCnt = (int)($item['neg_cnt'] ?? 0);
            $negSum = (float)($item['neg_sum'] ?? 0);

            $meta['zero_qty_item_count'] += $zeroCnt;
            $meta['null_qty_item_count'] += $nullCnt;
            $meta['negative_qty_item_count'] += $negCnt;
            $meta['negative_qty_sum'] = $this->normalizeProductQty((float)$meta['negative_qty_sum'] + $negSum);

            if ($knownQty <= 0) {
                // qty=0 / NULL / 负数不得折算为 1 混入真实产品销量榜
                continue;
            }
            if (!isset($merged[$product_name])) {
                $merged[$product_name] = ['product_name' => $product_name, 'count' => 0];
            }
            $merged[$product_name]['count'] += $knownQty;
        }

        foreach ((array)$legacyRows as $legacy) {
            $rawName = trim((string)($legacy['raw_product_name'] ?? ''));
            $orderCnt = (int)($legacy['order_count'] ?? 0);
            if ($orderCnt <= 0) {
                continue;
            }
            $isComposite = $this->isLegacyCompositeProductName($rawName);
            $displayName = ($rawName === '')
                ? '未识别历史产品'
                : ($isComposite ? '历史多产品/未识别汇总' : $rawName);
            $meta['missing_qty_order_count'] += $orderCnt;
            $meta['legacy_orders'][] = [
                'display_name' => $displayName,
                'raw_product_name' => $rawName,
                'order_count' => $orderCnt,
                'is_composite' => $isComposite,
            ];
        }

        $result = [];
        $knownTotal = 0.0;
        foreach ($merged as $row) {
            $knownTotal += (float)$row['count'];
            $row['count'] = $this->normalizeProductQty($row['count']);
            $result[] = $row;
        }
        $meta['known_qty_total'] = $this->normalizeProductQty($knownTotal);
        $meta['abnormal_qty_item_count'] = $meta['null_qty_item_count'] + $meta['negative_qty_item_count'];

        usort($result, function ($a, $b) {
            if ((float)$b['count'] !== (float)$a['count']) {
                return (float)$b['count'] <=> (float)$a['count'];
            }
            return strcmp((string)$a['product_name'], (string)$b['product_name']);
        });

        return [
            'items' => $result,
            'meta' => $meta,
        ];
    }

    // 产品按厂家/分类统计（兼容公开入口：拦截外部直接 HTTP 越权访问；强制服务端重算可信权限，忽略外部伪造 org/operatorScope）
    public function productCategoryCount($org = '', $timebucket = '', ?array $operatorScope = null)
    {
        if ($this->isDirectHttpAccessToInternalProductStats()) {
            return json(['code' => 403, 'msg' => '禁止直接访问内部统计接口'], 403);
        }
        $trustedAdmin = $this->loadTrustedProductAnalysisAdmin();
        $trustedOrg = is_array($trustedAdmin) ? (string)($trustedAdmin['org'] ?? '') : '';
        $trustedScope = $this->resolveProductAnalysisOperatorScope($trustedAdmin);
        return $this->buildProductCategoryCount($trustedOrg, (string)$timebucket, $trustedScope);
    }

    // 内部方法：按厂家/分类统计询盘及真实订单产品销量
    protected function buildProductCategoryCount($org, $timebucket, ?array $operatorScope = null): array
    {
        $l_where = [['l.status', '=', 1]];
        if (!empty($timebucket)) {
            $l_where[] = $this->getClientimeWhere($timebucket, 'l');
        }

        $o_where = [
            ['o.check_status', '=', 2],
            ['o.is_deleted', '=', 0],
        ];
        if (!empty($timebucket)) {
            $o_where[] = $this->buildTimeWhere($timebucket, 'o.order_time');
        }

        // 1) 询盘产品厂家汇总（移除 p.is_deleted=0 与 c.is_deleted=0，避免 LEFT JOIN 退化丢失历史数据）
        $operCatExpr = "COALESCE(NULLIF(TRIM(c.category_name), ''), '未识别历史厂家')";
        $query_oper = Db::table('crm_leads')
            ->alias('l')
            ->leftJoin('crm_products p', 'l.product_name = p.id')
            ->leftJoin('crm_product_category c', 'p.category_id = c.id')
            ->where($l_where)
            ->where('l.product_name', '<>', '')
            ->whereNotNull('l.product_name');
        $this->applyProductAnalysisLeadsScope($query_oper, $operatorScope, 'prod_oper_cat');

        $oper_prod_category = $query_oper
            ->group($operCatExpr)
            ->field($operCatExpr . ' as category_name, count(l.id) as count')
            ->order('count', 'desc')
            ->order('category_name', 'asc')
            ->select();

        // 2) 销售产品厂家汇总（优先 crm_order_item 明细真实 qty，0/NULL/负数不折算为 1；无明细历史订单单独记录笔数）
        $orderCatExpr = "COALESCE(NULLIF(TRIM(oi.supplier_name), ''), NULLIF(TRIM(c.category_name), ''), '未识别历史厂家')";
        $knownQtyExpr = "SUM(CASE WHEN oi.qty IS NOT NULL AND oi.qty > 0 THEN oi.qty ELSE 0 END)";
        $zeroCntExpr = "SUM(CASE WHEN oi.qty = 0 THEN 1 ELSE 0 END)";
        $nullCntExpr = "SUM(CASE WHEN oi.qty IS NULL THEN 1 ELSE 0 END)";
        $negCntExpr = "SUM(CASE WHEN oi.qty < 0 THEN 1 ELSE 0 END)";
        $negSumExpr = "SUM(CASE WHEN oi.qty < 0 THEN oi.qty ELSE 0 END)";

        $queryItems = Db::table('crm_client_order')
            ->alias('o')
            ->join('crm_order_item oi', 'o.id = oi.order_id')
            ->leftJoin('crm_products p', 'oi.product_id = p.id')
            ->leftJoin('crm_product_category c', 'COALESCE(NULLIF(oi.supplier_id, 0), p.category_id) = c.id')
            ->where($o_where);
        $this->applyProductAnalysisOrderScope($queryItems, $operatorScope);
        $itemRows = $queryItems
            ->group($orderCatExpr)
            ->field($orderCatExpr . ' as category_name, '
                . $knownQtyExpr . ' as known_qty, '
                . $zeroCntExpr . ' as zero_cnt, '
                . $nullCntExpr . ' as null_cnt, '
                . $negCntExpr . ' as neg_cnt, '
                . $negSumExpr . ' as neg_sum')
            ->select();

        // 历史无明细订单：保留历史分类识别追溯与订单笔数，严禁将订单笔数当作产品销量加进 SUM(qty)
        $queryLegacy = Db::table('crm_client_order')
            ->alias('o')
            ->where($o_where)
            ->whereRaw('NOT EXISTS (SELECT 1 FROM crm_order_item oi2 WHERE oi2.order_id = o.id)');
        $this->applyProductAnalysisOrderScope($queryLegacy, $operatorScope);
        $legacyRows = $queryLegacy->field('o.product_name')->select();

        $meta = $this->buildEmptyOrderQtyMeta();
        $merged = [];
        foreach ((array)$itemRows as $item) {
            $category_name = trim((string)($item['category_name'] ?? ''));
            if ($category_name === '') {
                $category_name = '未识别历史厂家';
            }
            $knownQty = (float)($item['known_qty'] ?? 0);
            $meta['zero_qty_item_count'] += (int)($item['zero_cnt'] ?? 0);
            $meta['null_qty_item_count'] += (int)($item['null_cnt'] ?? 0);
            $meta['negative_qty_item_count'] += (int)($item['neg_cnt'] ?? 0);
            $meta['negative_qty_sum'] = $this->normalizeProductQty((float)$meta['negative_qty_sum'] + (float)($item['neg_sum'] ?? 0));

            if ($knownQty <= 0) {
                continue;
            }
            if (!isset($merged[$category_name])) {
                $merged[$category_name] = ['category_name' => $category_name, 'count' => 0];
            }
            $merged[$category_name]['count'] += $knownQty;
        }

        if (!empty($legacyRows)) {
            $uniqueProdCatMap = $this->buildUniqueProductNameToCategoryMap();
            $legacyCatCounts = [];
            foreach ((array)$legacyRows as $legacy) {
                $pname = trim((string)($legacy['product_name'] ?? ''));
                $isComposite = $this->isLegacyCompositeProductName($pname);
                $category_name = (!$isComposite && $pname !== '' && isset($uniqueProdCatMap[$pname]))
                    ? $uniqueProdCatMap[$pname]
                    : '未识别历史厂家';
                $key = $category_name . '||' . $pname;
                if (!isset($legacyCatCounts[$key])) {
                    $legacyCatCounts[$key] = [
                        'display_name' => $category_name,
                        'raw_product_name' => $pname,
                        'order_count' => 0,
                        'is_composite' => $isComposite,
                    ];
                }
                $legacyCatCounts[$key]['order_count'] += 1;
                $meta['missing_qty_order_count'] += 1;
            }
            $meta['legacy_orders'] = array_values($legacyCatCounts);
        }

        $order_prod_category = [];
        $knownTotal = 0.0;
        foreach ($merged as $row) {
            $knownTotal += (float)$row['count'];
            $row['count'] = $this->normalizeProductQty($row['count']);
            $order_prod_category[] = $row;
        }
        $meta['known_qty_total'] = $this->normalizeProductQty($knownTotal);
        $meta['abnormal_qty_item_count'] = $meta['null_qty_item_count'] + $meta['negative_qty_item_count'];

        usort($order_prod_category, function ($a, $b) {
            if ((float)$b['count'] !== (float)$a['count']) {
                return (float)$b['count'] <=> (float)$a['count'];
            }
            return strcmp((string)$a['category_name'], (string)$b['category_name']);
        });

        return [
            'oper_prod_category' => $oper_prod_category ?: [],
            'order_prod_category' => $order_prod_category ?: [],
            'order_prod_category_meta' => $meta,
        ];
    }

    // 产品按地区/国家统计（兼容公开入口：拦截外部直接 HTTP 越权访问；强制服务端重算可信权限，忽略外部伪造 org/operatorScope）
    public function productCountryCount($org = '', $timebucket = '', ?array $operatorScope = null)
    {
        if ($this->isDirectHttpAccessToInternalProductStats()) {
            return json(['code' => 403, 'msg' => '禁止直接访问内部统计接口'], 403);
        }
        $trustedAdmin = $this->loadTrustedProductAnalysisAdmin();
        $trustedOrg = is_array($trustedAdmin) ? (string)($trustedAdmin['org'] ?? '') : '';
        $trustedScope = $this->resolveProductAnalysisOperatorScope($trustedAdmin);
        return $this->buildProductCountryCount($trustedOrg, (string)$timebucket, $trustedScope);
    }

    // 内部方法：按地区/国家统计询盘及真实订单产品销量
    protected function buildProductCountryCount($org, $timebucket, ?array $operatorScope = null): array
    {
        $l_where = [['l.status', '=', 1]];
        if (!empty($timebucket)) {
            $l_where[] = $this->getClientimeWhere($timebucket, 'l');
        }

        $o_where = [
            ['o.check_status', '=', 2],
            ['o.is_deleted', '=', 0],
        ];
        if (!empty($timebucket)) {
            $o_where[] = $this->buildTimeWhere($timebucket, 'o.order_time');
        }

        // 1) 询盘产品按地区统计
        $operProdExpr = "IFNULL(NULLIF(TRIM(p.product_name), ''), TRIM(l.product_name))";
        $query_oper = Db::table('crm_leads')
            ->alias('l')
            ->leftJoin('crm_products p', 'l.product_name = p.id')
            ->where($l_where)
            ->where('l.product_name', '<>', '')
            ->whereNotNull('l.product_name')
            ->where('l.xs_area', '<>', '')
            ->whereNotNull('l.xs_area');
        $this->applyProductAnalysisLeadsScope($query_oper, $operatorScope, 'prod_oper_area');

        $oper_prod_country = $query_oper
            ->group($operProdExpr . ', l.xs_area')
            ->field($operProdExpr . ' as product_name, l.xs_area as country, count(l.id) as count')
            ->order('product_name', 'asc')
            ->order('count', 'desc')
            ->select();

        // 2) 询盘产品厂家按地区统计
        $operCatExpr = "COALESCE(NULLIF(TRIM(c.category_name), ''), '未识别历史厂家')";
        $query_oper_cat = Db::table('crm_leads')
            ->alias('l')
            ->leftJoin('crm_products p', 'l.product_name = p.id')
            ->leftJoin('crm_product_category c', 'p.category_id = c.id')
            ->where($l_where)
            ->where('l.product_name', '<>', '')
            ->whereNotNull('l.product_name')
            ->where('l.xs_area', '<>', '')
            ->whereNotNull('l.xs_area');
        $this->applyProductAnalysisLeadsScope($query_oper_cat, $operatorScope, 'prod_oper_cat_area');

        $oper_prod_category_country = $query_oper_cat
            ->group($operCatExpr . ', l.xs_area')
            ->field($operCatExpr . ' as category_name, l.xs_area as country, count(l.id) as count')
            ->order('category_name', 'asc')
            ->order('count', 'desc')
            ->select();

        // 3) 订单产品按地区统计（优先 crm_order_item 真实 qty，0/NULL/负数不折算为 1；无明细历史订单单独记录笔数）
        $regionFilter = function ($query) {
            $query->where(function ($q) {
                $q->where('o.province', '<>', '')
                    ->whereNotNull('o.province')
                    ->where('o.city', '<>', '')
                    ->whereNotNull('o.city');
            })->whereOr(function ($q) {
                $q->where('o.country', '<>', '')
                    ->whereNotNull('o.country');
            });
        };

        $orderProdExpr = "COALESCE(NULLIF(TRIM(oi.product_name), ''), NULLIF(TRIM(p.product_name), ''), '未识别历史产品')";
        $knownQtyExpr = "SUM(CASE WHEN oi.qty IS NOT NULL AND oi.qty > 0 THEN oi.qty ELSE 0 END)";
        $zeroCntExpr = "SUM(CASE WHEN oi.qty = 0 THEN 1 ELSE 0 END)";
        $nullCntExpr = "SUM(CASE WHEN oi.qty IS NULL THEN 1 ELSE 0 END)";
        $negCntExpr = "SUM(CASE WHEN oi.qty < 0 THEN 1 ELSE 0 END)";
        $negSumExpr = "SUM(CASE WHEN oi.qty < 0 THEN oi.qty ELSE 0 END)";

        $queryItemsCountry = Db::table('crm_client_order')
            ->alias('o')
            ->join('crm_order_item oi', 'o.id = oi.order_id')
            ->leftJoin('crm_products p', 'oi.product_id = p.id')
            ->where($o_where)
            ->where($regionFilter);
        $this->applyProductAnalysisOrderScope($queryItemsCountry, $operatorScope);
        $itemCountryRows = $queryItemsCountry
            ->field($orderProdExpr . ' as product_name, o.province, o.city, o.country, '
                . $knownQtyExpr . ' as known_qty, '
                . $zeroCntExpr . ' as zero_cnt, '
                . $nullCntExpr . ' as null_cnt, '
                . $negCntExpr . ' as neg_cnt, '
                . $negSumExpr . ' as neg_sum')
            ->group($orderProdExpr . ', o.province, o.city, o.country')
            ->select();

        $queryLegacyCountry = Db::table('crm_client_order')
            ->alias('o')
            ->where($o_where)
            ->whereRaw('NOT EXISTS (SELECT 1 FROM crm_order_item oi2 WHERE oi2.order_id = o.id)')
            ->where($regionFilter);
        $this->applyProductAnalysisOrderScope($queryLegacyCountry, $operatorScope);
        $legacyCountryRows = $queryLegacyCountry
            ->field("TRIM(IFNULL(o.product_name, '')) as raw_product_name, o.province, o.city, o.country, COUNT(o.id) as order_count")
            ->group("TRIM(IFNULL(o.product_name, '')), o.province, o.city, o.country")
            ->select();

        $prodCountryMeta = $this->buildEmptyOrderQtyMeta();
        $merged = [];
        foreach ((array)$itemCountryRows as $item) {
            $region = $this->formatOrderRegionDisplay($item['province'] ?? '', $item['city'] ?? '', $item['country'] ?? '');
            if ($region === '') {
                continue;
            }
            $prodCountryMeta['zero_qty_item_count'] += (int)($item['zero_cnt'] ?? 0);
            $prodCountryMeta['null_qty_item_count'] += (int)($item['null_cnt'] ?? 0);
            $prodCountryMeta['negative_qty_item_count'] += (int)($item['neg_cnt'] ?? 0);
            $prodCountryMeta['negative_qty_sum'] = $this->normalizeProductQty((float)$prodCountryMeta['negative_qty_sum'] + (float)($item['neg_sum'] ?? 0));

            $knownQty = (float)($item['known_qty'] ?? 0);
            if ($knownQty <= 0) {
                continue;
            }
            $pname = trim((string)($item['product_name'] ?? ''));
            if ($pname === '') {
                $pname = '未识别历史产品';
            }
            $key = $pname . '|' . $region;
            if (!isset($merged[$key])) {
                $merged[$key] = [
                    'product_name' => $pname,
                    'country' => $region,
                    'count' => 0,
                ];
            }
            $merged[$key]['count'] += $knownQty;
        }
        foreach ((array)$legacyCountryRows as $legacy) {
            $region = $this->formatOrderRegionDisplay($legacy['province'] ?? '', $legacy['city'] ?? '', $legacy['country'] ?? '');
            $orderCnt = (int)($legacy['order_count'] ?? 0);
            if ($region === '' || $orderCnt <= 0) {
                continue;
            }
            $rawName = trim((string)($legacy['raw_product_name'] ?? ''));
            $isComposite = $this->isLegacyCompositeProductName($rawName);
            $prodCountryMeta['missing_qty_order_count'] += $orderCnt;
            $prodCountryMeta['legacy_orders'][] = [
                'display_name' => ($rawName === '') ? '未识别历史产品' : ($isComposite ? '历史多产品/未识别汇总' : $rawName),
                'raw_product_name' => $rawName,
                'country' => $region,
                'order_count' => $orderCnt,
                'is_composite' => $isComposite,
            ];
        }

        $order_prod_country = [];
        $prodCountryKnownTotal = 0.0;
        foreach ($merged as $row) {
            $prodCountryKnownTotal += (float)$row['count'];
            $row['count'] = $this->normalizeProductQty($row['count']);
            $order_prod_country[] = $row;
        }
        $prodCountryMeta['known_qty_total'] = $this->normalizeProductQty($prodCountryKnownTotal);
        $prodCountryMeta['abnormal_qty_item_count'] = $prodCountryMeta['null_qty_item_count'] + $prodCountryMeta['negative_qty_item_count'];

        usort($order_prod_country, function ($a, $b) {
            if ($a['product_name'] === $b['product_name']) {
                return (float)$b['count'] <=> (float)$a['count'];
            }
            return strcmp((string)$a['product_name'], (string)$b['product_name']);
        });

        // 4) 订单产品厂家按地区统计
        $orderCatExpr = "COALESCE(NULLIF(TRIM(oi.supplier_name), ''), NULLIF(TRIM(c.category_name), ''), '未识别历史厂家')";
        $queryCatItems = Db::table('crm_client_order')
            ->alias('o')
            ->join('crm_order_item oi', 'o.id = oi.order_id')
            ->leftJoin('crm_products p', 'oi.product_id = p.id')
            ->leftJoin('crm_product_category c', 'COALESCE(NULLIF(oi.supplier_id, 0), p.category_id) = c.id')
            ->where($o_where)
            ->where($regionFilter);
        $this->applyProductAnalysisOrderScope($queryCatItems, $operatorScope);
        $catItemRows = $queryCatItems
            ->field($orderCatExpr . ' as category_name, o.province, o.city, o.country, '
                . $knownQtyExpr . ' as known_qty, '
                . $zeroCntExpr . ' as zero_cnt, '
                . $nullCntExpr . ' as null_cnt, '
                . $negCntExpr . ' as neg_cnt, '
                . $negSumExpr . ' as neg_sum')
            ->group($orderCatExpr . ', o.province, o.city, o.country')
            ->select();

        $queryCatLegacy = Db::table('crm_client_order')
            ->alias('o')
            ->where($o_where)
            ->whereRaw('NOT EXISTS (SELECT 1 FROM crm_order_item oi2 WHERE oi2.order_id = o.id)')
            ->where($regionFilter);
        $this->applyProductAnalysisOrderScope($queryCatLegacy, $operatorScope);
        $catLegacyRows = $queryCatLegacy->field('o.product_name, o.province, o.city, o.country')->select();

        $catCountryMeta = $this->buildEmptyOrderQtyMeta();
        $merged_cat = [];
        foreach ((array)$catItemRows as $item) {
            $region = $this->formatOrderRegionDisplay($item['province'] ?? '', $item['city'] ?? '', $item['country'] ?? '');
            if ($region === '') {
                continue;
            }
            $catCountryMeta['zero_qty_item_count'] += (int)($item['zero_cnt'] ?? 0);
            $catCountryMeta['null_qty_item_count'] += (int)($item['null_cnt'] ?? 0);
            $catCountryMeta['negative_qty_item_count'] += (int)($item['neg_cnt'] ?? 0);
            $catCountryMeta['negative_qty_sum'] = $this->normalizeProductQty((float)$catCountryMeta['negative_qty_sum'] + (float)($item['neg_sum'] ?? 0));

            $knownQty = (float)($item['known_qty'] ?? 0);
            if ($knownQty <= 0) {
                continue;
            }
            $cname = trim((string)($item['category_name'] ?? ''));
            if ($cname === '') {
                $cname = '未识别历史厂家';
            }
            $key = $cname . '|' . $region;
            if (!isset($merged_cat[$key])) {
                $merged_cat[$key] = [
                    'category_name' => $cname,
                    'country' => $region,
                    'count' => 0,
                ];
            }
            $merged_cat[$key]['count'] += $knownQty;
        }

        if (!empty($catLegacyRows)) {
            $uniqueProdCatMap = $this->buildUniqueProductNameToCategoryMap();
            foreach ((array)$catLegacyRows as $legacy) {
                $region = $this->formatOrderRegionDisplay($legacy['province'] ?? '', $legacy['city'] ?? '', $legacy['country'] ?? '');
                if ($region === '') {
                    continue;
                }
                $pname = trim((string)($legacy['product_name'] ?? ''));
                $isComposite = $this->isLegacyCompositeProductName($pname);
                $cname = (!$isComposite && $pname !== '' && isset($uniqueProdCatMap[$pname]))
                    ? $uniqueProdCatMap[$pname]
                    : '未识别历史厂家';
                $catCountryMeta['missing_qty_order_count'] += 1;
                $catCountryMeta['legacy_orders'][] = [
                    'display_name' => $cname,
                    'raw_product_name' => $pname,
                    'country' => $region,
                    'order_count' => 1,
                    'is_composite' => $isComposite,
                ];
            }
        }

        $order_prod_category_country = [];
        $catCountryKnownTotal = 0.0;
        foreach ($merged_cat as $row) {
            $catCountryKnownTotal += (float)$row['count'];
            $row['count'] = $this->normalizeProductQty($row['count']);
            $order_prod_category_country[] = $row;
        }
        $catCountryMeta['known_qty_total'] = $this->normalizeProductQty($catCountryKnownTotal);
        $catCountryMeta['abnormal_qty_item_count'] = $catCountryMeta['null_qty_item_count'] + $catCountryMeta['negative_qty_item_count'];

        usort($order_prod_category_country, function ($a, $b) {
            if ($a['category_name'] === $b['category_name']) {
                return (float)$b['count'] <=> (float)$a['count'];
            }
            return strcmp((string)$a['category_name'], (string)$b['category_name']);
        });

        return [
            'oper_prod_country' => $oper_prod_country ?: [],
            'oper_prod_category_country' => $oper_prod_category_country ?: [],
            'order_prod_country' => $order_prod_country ?: [],
            'order_prod_category_country' => $order_prod_category_country ?: [],
            'order_prod_country_meta' => $prodCountryMeta,
            'order_prod_category_country_meta' => $catCountryMeta,
        ];
    }
}
