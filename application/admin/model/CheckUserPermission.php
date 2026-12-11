<?php

namespace app\admin\model;

use think\Db;

/**
 * 员工级检查权限配置。
 * 只负责 crm_check_user_permission 的查询与写入，不判断检查订单业务范围。
 */
class CheckUserPermission
{
    const TABLE = 'crm_check_user_permission';

    /**
     * @return array<string, mixed>|null
     */
    public function findByAdminAndPermission(int $adminId, string $permissionKey): ?array
    {
        if ($adminId <= 0 || $permissionKey === '') {
            return null;
        }
        $row = Db::name(self::TABLE)
            ->where('admin_id', $adminId)
            ->where('permission_key', $permissionKey)
            ->find();
        return is_array($row) && !empty($row) ? $row : null;
    }

    /**
     * @return array<string, mixed>|null
     */
    public function findById(int $id): ?array
    {
        if ($id <= 0) {
            return null;
        }
        $row = Db::name(self::TABLE)->where('id', $id)->find();
        return is_array($row) && !empty($row) ? $row : null;
    }

    /**
     * 新增关闭状态的授权。created_at / updated_at 交给数据库默认值，避免写成 Unix 时间戳。
     */
    public function insertDisabled(int $adminId, string $permissionKey, int $operatorId): int
    {
        $id = Db::name(self::TABLE)->insertGetId([
            'admin_id' => $adminId,
            'permission_key' => $permissionKey,
            'is_enabled' => 0,
            'created_by' => $operatorId,
            'updated_by' => $operatorId,
        ]);
        return (int)$id;
    }

    /**
     * 只更新开关和最后操作人。updated_at 由数据库 ON UPDATE 维护。
     */
    public function updateEnabled(int $id, int $isEnabled, int $operatorId): int
    {
        if ($id <= 0) {
            return 0;
        }
        return (int)Db::name(self::TABLE)
            ->where('id', $id)
            ->update([
                'is_enabled' => $isEnabled === 1 ? 1 : 0,
                'updated_by' => $operatorId,
            ]);
    }

    /**
     * @return int[]
     */
    public function columnAdminIds(string $permissionKey): array
    {
        if ($permissionKey === '') {
            return [];
        }
        $ids = Db::name(self::TABLE)
            ->where('permission_key', $permissionKey)
            ->column('admin_id');
        $out = [];
        foreach ((array)$ids as $id) {
            $adminId = (int)$id;
            if ($adminId > 0) {
                $out[] = $adminId;
            }
        }
        return array_values(array_unique($out));
    }

    /**
     * @return array<string, mixed>|null
     */
    public function findPresentedById(int $id, string $permissionKey): ?array
    {
        if ($id <= 0 || $permissionKey === '') {
            return null;
        }
        $row = $this->newConfigQuery($permissionKey, '', null)
            ->where('p.id', $id)
            ->field('p.id,p.admin_id,p.permission_key,p.is_enabled,p.created_by,p.updated_by,p.created_at,p.updated_at,a.username,a.group_id,a.team_name,a.org,a.is_open,g.title as group_name,op.username as updated_by_name')
            ->find();
        return is_array($row) && !empty($row) ? $row : null;
    }

    /**
     * @return array{count:int,rows:array<int,array<string,mixed>>}
     */
    public function paginateConfig(string $permissionKey, string $username, ?int $isEnabled, int $page, int $limit): array
    {
        $count = (int)$this->newConfigQuery($permissionKey, $username, $isEnabled)->count();
        $rows = $this->newConfigQuery($permissionKey, $username, $isEnabled)
            ->field('p.id,p.admin_id,p.permission_key,p.is_enabled,p.created_by,p.updated_by,p.created_at,p.updated_at,a.username,a.group_id,a.team_name,a.org,a.is_open,g.title as group_name,op.username as updated_by_name')
            ->order('p.id', 'desc')
            ->page($page, $limit)
            ->select();
        return [
            'count' => $count,
            'rows' => is_array($rows) ? $rows : [],
        ];
    }

    /**
     * @param int|null $isEnabled null 表示不按开关筛选
     * @return \think\db\Query
     */
    private function newConfigQuery(string $permissionKey, string $username, ?int $isEnabled)
    {
        $query = Db::name(self::TABLE)->alias('p')
            ->leftJoin('admin a', 'a.admin_id = p.admin_id')
            ->leftJoin('auth_group g', 'g.group_id = a.group_id')
            ->leftJoin('admin op', 'op.admin_id = p.updated_by')
            ->where('p.permission_key', $permissionKey);
        if ($username !== '') {
            $query->where('a.username', 'like', '%' . $username . '%');
        }
        if ($isEnabled !== null) {
            $query->where('p.is_enabled', $isEnabled);
        }
        return $query;
    }
}
