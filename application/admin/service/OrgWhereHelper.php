<?php

namespace app\admin\service;

/**
 * 组织查询条件工具（无 HTTP / Controller 初始化副作用）
 *
 * 语义与 Common::getOrg / Common::getOrgWhere 保持一致，供 Model / Service 复用，
 * 避免在业务查询中 new Controller 触发 Common::initialize()。
 */
class OrgWhereHelper
{
    /** 与 Common::$org_fgx 默认值一致 */
    const ORG_SEPARATOR = ',';

    /**
     * 将逗号包裹的组织字符串拆成组织列表
     *
     * @param string $org
     * @param string $separator
     * @return string[]
     */
    public static function getOrg($org, $separator = self::ORG_SEPARATOR)
    {
        return explode($separator, trim((string)$org, $separator));
    }

    /**
     * 生成组织范围 where 闭包：精确 in + 逗号包裹 like
     *
     * @param string $org
     * @param string $alias 表别名（不含点号）
     * @param string $separator
     * @return \Closure
     */
    public static function getOrgWhere($org, $alias = '', $separator = self::ORG_SEPARATOR)
    {
        return function ($query) use ($org, $alias, $separator) {
            $orgList = self::getOrg($org, $separator);
            $prefix = $alias ? $alias . '.' : '';
            $query->where($prefix . 'org', 'in', $orgList);
            foreach ($orgList as $v) {
                $query->whereOr($prefix . 'org', 'like', '%' . $separator . $v . $separator . '%');
            }
        };
    }
}
