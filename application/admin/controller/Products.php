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
        $current_admin = Admin::getMyInfo();
        $data['org'] = trim((string)($current_admin['org'] ?? ''), $this->org_fgx);
        if (request()->isPost()) {
            $keyword  = Request::param('keyword') ?? [];
            $timebucket = !empty($keyword['timebucket']) ? $keyword['timebucket'] : ($keyword['at_time'] ?? '');
            $operatorScope = $this->resolveProductAnalysisOperatorScope($current_admin);

            // 询盘产品排行
            $oper_prod = $this->getOperProdData($current_admin['org'], $timebucket, $operatorScope);

            // 销售产品排行（优先 crm_order_item 明细，兼容无明细历史订单）
            $order_prod = $this->getOrderProdData($current_admin['org'], $timebucket, $operatorScope);

            $data['product_data']['oper_prod'] = $oper_prod;
            $data['product_data']['order_prod'] = $order_prod;
            $data['product_data'] = array_merge($data['product_data'], $this->productCategoryCount($current_admin['org'], $timebucket, $operatorScope));
            $data['product_data'] = array_merge($data['product_data'], $this->productCountryCount($current_admin['org'], $timebucket, $operatorScope));
            $this->assign('data', $data);
            return $this->fetch('main_content');
        }
        $this->assign('data', $data);
        return $this->fetch();
    }

    /**
     * 解析当前登录人在「产品分析」页面的运营数据范围：
     * - 超管、产品总监及其他非运营管理角色：返回 null（全局历史统计，不绑定当前活跃运营端口白名单）
     * - 普通运营人员（group_id = yygid）：复用 OperatorInquiryScopeService（含刘彪整 C 端特例、普通空端口 fail-closed）
     *
     * @param array|null $currentAdmin
     * @return array|null
     */
    private function resolveProductAnalysisOperatorScope(?array $currentAdmin = null): ?array
    {
        if ($currentAdmin === null) {
            $currentAdmin = Admin::getMyInfo();
        }
        $adminId = (int)($currentAdmin['admin_id'] ?? session('aid'));
        $adminInfo = $adminId > 0
            ? Db::table('admin')->where('admin_id', $adminId)->find()
            : null;
        if (!is_array($adminInfo) || empty($adminInfo)) {
            $adminInfo = is_array($currentAdmin) ? $currentAdmin : [];
        }

        $groupId = (int)($adminInfo['group_id'] ?? 0);
        $username = trim((string)($adminInfo['username'] ?? ''));
        $isSuper = ((int)session('aid') === 1) || ($groupId === 1) || ($username === 'admin');
        if ($isSuper || $groupId !== (int)$this->yygid) {
            return null;
        }

        return OperatorInquiryScopeService::resolveScope($adminInfo);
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

    // 获取销售产品排行数据（优先 crm_order_item 明细按 qty 统计，兼容历史无明细订单）
    private function getOrderProdData($org, $timebucket, ?array $operatorScope = null)
    {
        $o_where = [
            ['o.check_status', '=', 2],
            ['o.is_deleted', '=', 0],
        ];
        if (!empty($timebucket)) {
            $o_where[] = $this->buildTimeWhere($timebucket, 'o.order_time');
        }

        $prodNameExpr = "COALESCE(NULLIF(TRIM(oi.product_name), ''), NULLIF(TRIM(p.product_name), ''), '未识别历史产品')";
        $qtyExpr = "SUM(CASE WHEN oi.qty IS NOT NULL AND oi.qty > 0 THEN oi.qty ELSE 1 END)";

        // 1) 优先按 crm_order_item 明细统计（按 PK 关联 crm_products，避免同名不同供应商重复放大）
        $queryItems = Db::table('crm_client_order')
            ->alias('o')
            ->join('crm_order_item oi', 'o.id = oi.order_id')
            ->leftJoin('crm_products p', 'oi.product_id = p.id')
            ->where($o_where);
        $this->applyProductAnalysisOrderScope($queryItems, $operatorScope);
        $itemRows = $queryItems
            ->group($prodNameExpr)
            ->field($prodNameExpr . ' as product_name, ' . $qtyExpr . ' as count')
            ->select();

        // 2) 兼容无任何明细行的历史有效订单（不得重复统计已有明细的订单）
        $legacyNameExpr = "COALESCE(NULLIF(TRIM(o.product_name), ''), '未识别历史产品')";
        $queryLegacy = Db::table('crm_client_order')
            ->alias('o')
            ->where($o_where)
            ->whereRaw('NOT EXISTS (SELECT 1 FROM crm_order_item oi2 WHERE oi2.order_id = o.id)');
        $this->applyProductAnalysisOrderScope($queryLegacy, $operatorScope);
        $legacyRows = $queryLegacy
            ->group($legacyNameExpr)
            ->field($legacyNameExpr . ' as product_name, COUNT(o.id) as count')
            ->select();

        $merged = [];
        foreach ((array)$itemRows as $item) {
            $product_name = trim((string)($item['product_name'] ?? ''));
            if ($product_name === '') {
                $product_name = '未识别历史产品';
            }
            if (!isset($merged[$product_name])) {
                $merged[$product_name] = ['product_name' => $product_name, 'count' => 0];
            }
            $merged[$product_name]['count'] += (float)($item['count'] ?? 0);
        }
        foreach ((array)$legacyRows as $item) {
            $product_name = trim((string)($item['product_name'] ?? ''));
            if ($product_name === '') {
                $product_name = '未识别历史产品';
            }
            if (!isset($merged[$product_name])) {
                $merged[$product_name] = ['product_name' => $product_name, 'count' => 0];
            }
            $merged[$product_name]['count'] += (float)($item['count'] ?? 0);
        }

        $result = [];
        foreach ($merged as $row) {
            $row['count'] = $this->normalizeProductQty($row['count']);
            $result[] = $row;
        }

        usort($result, function ($a, $b) {
            if ((float)$b['count'] !== (float)$a['count']) {
                return (float)$b['count'] <=> (float)$a['count'];
            }
            return strcmp((string)$a['product_name'], (string)$b['product_name']);
        });

        return $result;
    }

    // 产品按厂家/分类统计
    public function productCategoryCount($org, $timebucket, ?array $operatorScope = null)
    {
        if (func_num_args() < 3) {
            $operatorScope = $this->resolveProductAnalysisOperatorScope();
        }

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

        // 2) 销售产品厂家汇总（优先 crm_order_item 明细 + 主键关联厂家，兼容无明细历史订单）
        $orderCatExpr = "COALESCE(NULLIF(TRIM(oi.supplier_name), ''), NULLIF(TRIM(c.category_name), ''), '未识别历史厂家')";
        $qtyExpr = "SUM(CASE WHEN oi.qty IS NOT NULL AND oi.qty > 0 THEN oi.qty ELSE 1 END)";

        $queryItems = Db::table('crm_client_order')
            ->alias('o')
            ->join('crm_order_item oi', 'o.id = oi.order_id')
            ->leftJoin('crm_products p', 'oi.product_id = p.id')
            ->leftJoin('crm_product_category c', 'COALESCE(NULLIF(oi.supplier_id, 0), p.category_id) = c.id')
            ->where($o_where);
        $this->applyProductAnalysisOrderScope($queryItems, $operatorScope);
        $itemRows = $queryItems
            ->group($orderCatExpr)
            ->field($orderCatExpr . ' as category_name, ' . $qtyExpr . ' as count')
            ->select();

        // 历史无明细订单兜底（确定性唯一匹配，禁止非唯一产品名 SQL JOIN 放大计数）
        $queryLegacy = Db::table('crm_client_order')
            ->alias('o')
            ->where($o_where)
            ->whereRaw('NOT EXISTS (SELECT 1 FROM crm_order_item oi2 WHERE oi2.order_id = o.id)');
        $this->applyProductAnalysisOrderScope($queryLegacy, $operatorScope);
        $legacyRows = $queryLegacy->field('o.product_name')->select();

        $merged = [];
        foreach ((array)$itemRows as $item) {
            $category_name = trim((string)($item['category_name'] ?? ''));
            if ($category_name === '') {
                $category_name = '未识别历史厂家';
            }
            if (!isset($merged[$category_name])) {
                $merged[$category_name] = ['category_name' => $category_name, 'count' => 0];
            }
            $merged[$category_name]['count'] += (float)($item['count'] ?? 0);
        }

        if (!empty($legacyRows)) {
            $uniqueProdCatMap = $this->buildUniqueProductNameToCategoryMap();
            foreach ((array)$legacyRows as $legacy) {
                $pname = trim((string)($legacy['product_name'] ?? ''));
                $category_name = ($pname !== '' && isset($uniqueProdCatMap[$pname]))
                    ? $uniqueProdCatMap[$pname]
                    : '未识别历史厂家';
                if (!isset($merged[$category_name])) {
                    $merged[$category_name] = ['category_name' => $category_name, 'count' => 0];
                }
                $merged[$category_name]['count'] += 1;
            }
        }

        $order_prod_category = [];
        foreach ($merged as $row) {
            $row['count'] = $this->normalizeProductQty($row['count']);
            $order_prod_category[] = $row;
        }
        usort($order_prod_category, function ($a, $b) {
            if ((float)$b['count'] !== (float)$a['count']) {
                return (float)$b['count'] <=> (float)$a['count'];
            }
            return strcmp((string)$a['category_name'], (string)$b['category_name']);
        });

        return [
            'oper_prod_category' => $oper_prod_category ?: [],
            'order_prod_category' => $order_prod_category ?: [],
        ];
    }

    // 产品按地区/国家统计
    public function productCountryCount($org, $timebucket, ?array $operatorScope = null)
    {
        if (func_num_args() < 3) {
            $operatorScope = $this->resolveProductAnalysisOperatorScope();
        }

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

        // 3) 订单产品按地区统计（优先 crm_order_item 明细 + qty，兼容历史无明细订单）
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
        $qtyExpr = "SUM(CASE WHEN oi.qty IS NOT NULL AND oi.qty > 0 THEN oi.qty ELSE 1 END)";

        $queryItemsCountry = Db::table('crm_client_order')
            ->alias('o')
            ->join('crm_order_item oi', 'o.id = oi.order_id')
            ->leftJoin('crm_products p', 'oi.product_id = p.id')
            ->where($o_where)
            ->where($regionFilter);
        $this->applyProductAnalysisOrderScope($queryItemsCountry, $operatorScope);
        $itemCountryRows = $queryItemsCountry
            ->field($orderProdExpr . ' as product_name, o.province, o.city, o.country, ' . $qtyExpr . ' as count')
            ->group($orderProdExpr . ', o.province, o.city, o.country')
            ->select();

        $legacyProdExpr = "COALESCE(NULLIF(TRIM(o.product_name), ''), '未识别历史产品')";
        $queryLegacyCountry = Db::table('crm_client_order')
            ->alias('o')
            ->where($o_where)
            ->whereRaw('NOT EXISTS (SELECT 1 FROM crm_order_item oi2 WHERE oi2.order_id = o.id)')
            ->where($regionFilter);
        $this->applyProductAnalysisOrderScope($queryLegacyCountry, $operatorScope);
        $legacyCountryRows = $queryLegacyCountry
            ->field($legacyProdExpr . ' as product_name, o.province, o.city, o.country, COUNT(o.id) as count')
            ->group($legacyProdExpr . ', o.province, o.city, o.country')
            ->select();

        $merged = [];
        foreach (array_merge((array)$itemCountryRows, (array)$legacyCountryRows) as $item) {
            $region = $this->formatOrderRegionDisplay($item['province'] ?? '', $item['city'] ?? '', $item['country'] ?? '');
            if ($region === '') {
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
            $merged[$key]['count'] += (float)($item['count'] ?? 0);
        }

        $order_prod_country = [];
        foreach ($merged as $row) {
            $row['count'] = $this->normalizeProductQty($row['count']);
            $order_prod_country[] = $row;
        }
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
            ->field($orderCatExpr . ' as category_name, o.province, o.city, o.country, ' . $qtyExpr . ' as count')
            ->group($orderCatExpr . ', o.province, o.city, o.country')
            ->select();

        $queryCatLegacy = Db::table('crm_client_order')
            ->alias('o')
            ->where($o_where)
            ->whereRaw('NOT EXISTS (SELECT 1 FROM crm_order_item oi2 WHERE oi2.order_id = o.id)')
            ->where($regionFilter);
        $this->applyProductAnalysisOrderScope($queryCatLegacy, $operatorScope);
        $catLegacyRows = $queryCatLegacy->field('o.product_name, o.province, o.city, o.country')->select();

        $merged_cat = [];
        foreach ((array)$catItemRows as $item) {
            $region = $this->formatOrderRegionDisplay($item['province'] ?? '', $item['city'] ?? '', $item['country'] ?? '');
            if ($region === '') {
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
            $merged_cat[$key]['count'] += (float)($item['count'] ?? 0);
        }

        if (!empty($catLegacyRows)) {
            $uniqueProdCatMap = $this->buildUniqueProductNameToCategoryMap();
            foreach ((array)$catLegacyRows as $legacy) {
                $region = $this->formatOrderRegionDisplay($legacy['province'] ?? '', $legacy['city'] ?? '', $legacy['country'] ?? '');
                if ($region === '') {
                    continue;
                }
                $pname = trim((string)($legacy['product_name'] ?? ''));
                $cname = ($pname !== '' && isset($uniqueProdCatMap[$pname]))
                    ? $uniqueProdCatMap[$pname]
                    : '未识别历史厂家';
                $key = $cname . '|' . $region;
                if (!isset($merged_cat[$key])) {
                    $merged_cat[$key] = [
                        'category_name' => $cname,
                        'country' => $region,
                        'count' => 0,
                    ];
                }
                $merged_cat[$key]['count'] += 1;
            }
        }

        $order_prod_category_country = [];
        foreach ($merged_cat as $row) {
            $row['count'] = $this->normalizeProductQty($row['count']);
            $order_prod_category_country[] = $row;
        }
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
        ];
    }
}
