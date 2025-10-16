# 短链接项目


## 搭建项目的框架

1. 建库建表
```
新建发号器表

CREATE TABLE `sequence` (
`id` bigint(20) unsigned NOT NULL AUTO_INCREMENT,
`stub` varchar(1) NOT NULL,
`timestamp` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
PRIMARY KEY (`id`),
UNIQUE KEY `idx_uniq_stub` (`stub`)
) ENGINE=MyISAM DEFAULT CHARSET=utf8 COMMENT = '序号表';

新建长连接短链接项目映射表

CREATE TABLE `short_url_map` (
`id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
`create_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
`create_by` VARCHAR(64) NOT NULL DEFAULT '' COMMENT '创建者',
`is_del` tinyint UNSIGNED NOT NULL DEFAULT '0' COMMENT '是否删除：0正常1删除',
`lurl` varchar(2048) DEFAULT NULL COMMENT '⻓链接',
`md5` char(32) DEFAULT NULL COMMENT '⻓链接MD5',
`surl` varchar(11) DEFAULT NULL COMMENT '短链接',
PRIMARY KEY (`id`),
INDEX(`is_del`),
UNIQUE(`md5`),
UNIQUE(`surl`)
)ENGINE=INNODB DEFAULT CHARSET=utf8mb4 COMMENT = '⻓短链映射表';
```

2. 搭建go-zero框架的骨架
编写'api'文件，使用gpctl命令生成代码

根据api文件生成go代码
goctl api go -api shortener.api -dir .

3. 根据数据表生成model层代码
   goctl model mysql datasource -url="root:123456@tcp(127.0.0.1:13306)/shortener" -table="sequence" -dir="./model" 

4. 下载项目依赖
go mod tidy

5. 运行项目
   go run shortener.go

6. 修改配置结构体和配置文件
注意：两边要对齐

## 参数校验
1.go-zero框架的参数校验
github.com/go-playground/validator/v10
下载依赖，导入依赖

在api中为结构体添加validate tag，并添加参数校验

## 查看短链接
### 缓存版

有两种方式，
1. 使用自己实现的缓存，surl -> lurl,能节省缓存数据量
2. 使用go-zero自带的缓存，surl -> 数据行，不需要自己实现，开发量小

这里使用第二种：
1. 添加缓存配置
 - 配置文件
 - 配置config结构体
2. 删除旧的model层代码
 -删除 shorturlmapmodel.go
3. 重新生成model层代码
```bash
 goctl model mysql datasource -url="root:123456@tcp(127.0.0.1:13306)/shortener" -table="sequence" -dir="./model" -c
```
4. 修改svccontext层代码
