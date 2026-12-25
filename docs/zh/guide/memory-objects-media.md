---
title: 文件记忆、对象引用与媒体投影
description: 绑定有版本的记忆、导入智能体对象，并将媒体投影到服务模型支持的请求格式。
---

# 记忆、对象与媒体

**Feature：**基础版本提供记忆、对象和媒体；`mem0` 提供 Mem0 记录存储。资源绑定到所属能力。宿主另用私有检查点存储保存执行状态。

## 加载记忆并导出对象

1. 注册 `FileMemoryCapability`，通过 `with_input(memory.owner().clone(), mounts)` 传入 `FileMemoryMounts`。为挂载设置获准的存储与访问模式。`always_load` 选择文件，将其作为有大小限制的不可信上下文，在新普通输入的首次请求前提供。写入文件时核对已观察到的版本；可见范围变化时更换 cursor key。
2. 对可搜索、按需召回的记忆使用 `RecordMemoryCapability` 和 `RecordMemoryMounts`。启用 `mem0` 后可以为 Platform 或 OSS 绑定 `Mem0RecordStore`。共享命名空间提供搜索、列表和新增；更新和删除需要能强制实施范围约束的后端。
3. 注册 `ObjectStoreCapability`，通过 `with_owner_object_export` 绑定限定范围的 `ObjectStore` 和 `ObjectExport`。将获准访问的环境路径传给 `asset_ref`。返回的 `owlagent-object://obj_*` URI 经过所属能力的发布器和解析器，定位到存储中的不可变字节。按保留策略延长需要长期保存的对象的生命周期。

派发时，仅声明支持对象引用的工具参数位可使用引用。读取任何字节前先授权具体用途。对象 URI、目录范围和实际字节应与工具的公开摘要分别验证。

## 投影媒体并保留原始历史

通过 `RunBindings::with_media_projection` 设置服务模型限制。例如设置 `ContentFilter.max_media_items = Some(0)` 和 `lossy = true`，预备请求会用省略提示替代媒体，检查点历史仍保存原始媒体。用 `with_file_media_understanding` 绑定独立授权和计量的读取模型；`MediaUrlCapability` 可绑定单跳抓取器；宿主能够核对发布结果时，还可绑定原生图片保存器。

`full_host` 比较预备请求与已提交的规范历史：文件记忆只注入请求，媒体根据限制省略，`asset_ref` 返回的引用仍能读回原始文件。
