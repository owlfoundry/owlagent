---
title: 为智能体配置有范围的记忆、对象与模型媒体
description: 为 OwlAgent 配置版本化文件记忆、可搜索记录、对象传递和按模型路由的媒体披露。
---

# 记忆、对象与媒体

让智能体跨会话查阅操作手册、召回客户偏好，或通过引用在工具之间传递同一张图片。基础 SDK 提供文件记忆、记录记忆、对象接口和媒体投影；宿主为每次运行绑定有明确范围的后端。使用 Mem0 记录适配器时才需要启用 `mem0`。

## 选择合适的存储

| 希望保存的内容               | 选用组件                                                 | 智能体的使用方式                         |
| ---------------------------- | -------------------------------------------------------- | ---------------------------------------- |
| 共享 Markdown 手册、用户笔记 | `FileMemoryCapability` 和 `FileMemoryStore`              | 按路径读取、搜索文本，基于已观察版本编辑 |
| 可检索的事实或偏好           | `RecordMemoryCapability` 和 `RecordMemoryStore`          | 搜索与枚举集合，显式增删改记录           |
| 需要在工具间传递的不可变文件 | `ObjectStoreCapability`、`ObjectStore` 和 `ObjectExport` | 导入一次，再把 URI 传给获准的目标        |
| 用于恢复的私有运行状态       | 通过[宿主检查点](./host-runs)绑定 `StateBlobStore`       | 从已提交检查点恢复运行输入和未结事项     |

同一个智能体可以绑定多种资源。例如，可以把共享手册挂为只读，再给客户自己的偏好集合授予写权限。打开每种可变资源前，用已认证的账号信息选择命名空间。

## 挂载版本化文件记忆

`FileMemoryMounts` 是某个 `FileMemoryCapability` 的运行访问清单。`LocalDirFileStore` 提供本地目录参考实现。为每个存储范围设置稳定的 `cursor_key`；可见树或文件范围变化时，换用新的 key。`always_load` 列出新输入需要附带的有界上下文文件，适合简短、经常用到的文档。

```rust
use owlagent::RunBindings;
use owlagent::harness::capability::{
    MemoryAccess,
    file_memory::{FileMemoryCapability, FileMemoryMount, FileMemoryMounts},
};
use owlagent::storage::{
    StoreError, memory::file::DEFAULT_WRITE_BYTES, reference::LocalDirFileStore,
};
use std::{path::Path, sync::Arc};

async fn bind_runbook<'a>(
    bindings: RunBindings<'a>,
    memory: &FileMemoryCapability,
    root: &Path,
    tenant_scope: &str,
    cursor_key: String,
) -> Result<RunBindings<'a>, StoreError> {
    let store = LocalDirFileStore::open(root, tenant_scope, DEFAULT_WRITE_BYTES).await?;
    let mount = FileMemoryMount {
        name: "runbook".into(),
        cursor_key,
        access: MemoryAccess::ReadOnly,
        always_load: vec!["overview.md".into()],
        store: Arc::new(store),
    };
    Ok(bindings.with_capability_input(memory, FileMemoryMounts(vec![mount])))
}
```

为编辑型智能体设置单独的文件树，并授予 `MemoryAccess::ReadWrite`。先通过 `memory_file_view` 读取 `notes.md`，再提交范围明确的 `memory_file_edit`，最后核对修改结果。编辑要求 `old_string` 精确匹配一次；删除则要传入读取时返回的精确版本。如果其他写入方已改动文件，存储会报告版本冲突。先读新版本，判断意图是否仍适用，再提出新的编辑，保留并发写入的内容。

## 加入可搜索的记录

和文件能力一起注册 `RecordMemoryCapability`，每次为当前用户绑定 `RecordMemoryMounts`。每个挂载对应一个集合，声明读写权限；设置 `recall: true` 可在运行开始时召回相关信息。任务执行中也可以通过 `memory_record_search` 检索特定事实。记录更新以最后接纳的一次写入为准；多人编辑且需要冲突检查的文本更适合文件记忆。

下面把已部署的 Mem0 接入为只读偏好集合。宿主传入服务 origin、凭据和用户命名空间。平台服务用 `Mem0Backend::Platform`，自行托管用 `Mem0Backend::Oss`。先使用默认的公网策略，仅为已获准的私有端点显式开放内网访问。

```rust
use owlagent::RunBindings;
use owlagent::harness::capability::{
    MemoryAccess,
    record_memory::{RecordMemoryCapability, RecordMemoryMount, RecordMemoryMounts},
};
use owlagent::storage::{
    StoreError,
    memory::mem0::{Mem0Backend, Mem0RecordStore},
};
use std::sync::Arc;

fn bind_preferences<'a>(
    bindings: RunBindings<'a>,
    memory: &RecordMemoryCapability,
    backend: Mem0Backend,
    origin: &str,
    user_id: &str,
    credential: &str,
) -> Result<RunBindings<'a>, StoreError> {
    let store = Mem0RecordStore::new(backend, origin, user_id, credential)?;
    Ok(bindings.with_capability_input(
        memory,
        RecordMemoryMounts(vec![RecordMemoryMount {
            name: "preferences".into(),
            cursor_key: format!("preferences:{user_id}"),
            access: MemoryAccess::ReadOnly,
            recall: true,
            store: Arc::new(store),
        }]),
    ))
}
```

## 导入对象并在工具间传递

运行绑定了可读的[环境挂载](./environments)时，`ObjectStoreCapability` 可以提供 `asset_ref`。`ObjectExport` 把能力连接到有范围的存储，并提供 URI 解析、可选的发布回调和导出授权检查。单进程可从 `ObjectExport::direct` 起步，它在内存里保存关联。要跨运行传递，则在宿主目录中持久保存 URI 与引用的关联，把该受众有权使用的发布和解析回调传给 `ObjectExport`。

```rust
use owlagent::RunBindings;
use owlagent::harness::tools::{
    ObjectExport, ObjectExportAuthority, ObjectExportResolver, ObjectRefTools,
    ObjectReferencePublisher,
};
use owlagent::storage::object::ObjectStore;
use std::sync::Arc;

fn bind_catalog<'a>(
    bindings: RunBindings<'a>,
    store: Arc<dyn ObjectStore>,
    resolve: Arc<ObjectExportResolver>,
    publish: Arc<ObjectReferencePublisher>,
    authorize: Arc<ObjectExportAuthority>,
    rules: ObjectRefTools,
) -> RunBindings<'a> {
    bindings.with_object_store_export(ObjectExport {
        store,
        resolve,
        publish: Some(publish),
        authorize,
        rules,
        max_dispatch_bytes: 64 * 1024,
    })
}
```

1. 在智能体上注册 `ObjectStoreCapability`，授予运行读取 `review/notes.txt` 的权限，然后用下面的参数调用 `asset_ref`。
2. 保存返回值的 `ref` 字段，形如 `owlagent-object://obj_…`。可以直接交给 `asset_info`，也可以把完整 URI 作为另一工具已声明兼容的引用字段值。
3. 如果需要替换工具入参，在 `ObjectRefTools` 中放行精确的预备调用目标，登记工具支持的对象字段，再由 `ObjectExport.authorize` 检查该对象、工具与操作的组合。之后 Harness 才解析引用，并将有界载荷读入兼容的派发形式。

```json
{"alias":"review","path":"notes.txt","media_type":"text/plain"}
```

为外部接收方分别授权；对 MCP 使用带来源的完整原生工具名。先解析分类所需的元数据，再授权读取载荷。审查期间若目标或对象声明发生变化，由宿主重新核对。

## 按所选模型投影媒体

`MediaProjection` 为供应商准备请求，保留规范历史中的原始内容。提示中有大量重复普通图片时，可以开启 `reference_duplicate_images`：第一处图片添加 `[image:img-N]` 锚点，后续重复图片引用它。可交互截图保留坐标几何，也不参与此类去重。供应商文件需用 `ProviderFileAuthorizer` 检查精确的模型路由、文件 ID 和 MIME 类型。

```rust
use owlagent::harness::capability::media::MediaProjection;
use owlagent::{RunBindings, model::ProviderFileAuthorizer};
use std::sync::Arc;

fn media_policy(
    bindings: RunBindings<'_>,
    authorize: Arc<ProviderFileAuthorizer>,
) -> RunBindings<'_> {
    bindings
        .with_provider_file_authorizer(authorize)
        .with_media_projection(MediaProjection {
            reference_duplicate_images: true,
            ..Default::default()
        })
}
```

编写授权回调时，把认证租户和文件所属的供应商范围纳入查验。切换备用路由或从检查点恢复时，也执行相同检查。如果新路由无法使用必需文件，返回相应的披露或投影错误，并请调用方提供经授权的替代资源。媒体相关延迟可通过[可观测性](./observability)查看。
