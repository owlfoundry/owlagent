---
title: 文件记忆、对象引用与媒体投影
description: 绑定有版本的记忆、导入智能体对象，并将媒体投影到服务模型支持的请求格式。
---

# 记忆、对象与媒体

把 `review` 挂载里的文件交给模型，后续通过引用复用不可变对象。基础版本已包含记忆、对象存储接口和媒体投影。宿主提供限定范围的存储、带授权与发布解析回调的 `ObjectExport`，以及[挂载目录](./environments)。

## 导入文件

分别用 `objects` 和 `memory` 注册 `ObjectStoreCapability` 和 `FileMemoryCapability`。给记忆能力传入 `FileMemoryMounts`，给对象能力绑定导出接口：

```rust
let bindings = bindings
    .with_input(memory.owner().clone(), memory_mounts)
    .with_owner_object_export(objects.owner().clone(), export);
let (bindings, controller) = bindings.with_environment(catalog);
```

调用 `asset_ref` 时传入：

```json
{"alias":"review","path":"notes.txt","media_type":"text/plain"}
```

将返回的 `owlagent-object://obj_…` URI 传给支持引用的工具字段，由同一对象能力解析。每次使用前都要先授权；拒绝时不能读取任何载荷字节。

`always_load` 会在新请求中注入有大小限制的文件记忆。写入时带上读到的版本。可搜索的记录使用 `RecordMemoryCapability`，接入 Mem0 时启用 `mem0`。检查点私有数据另存到 `StateBlobStore`。

## 减少重复图片传输

```rust
use owlagent::harness::capability::media::MediaProjection;

let bindings = bindings
    .with_provider_file_authorizer(authorize_file)
    .with_media_projection(MediaProjection {
        reference_duplicate_images: true,
        ..Default::default()
    });
```

启用 `reference_duplicate_images` 后，第一张普通内联图片会获得 `[image:img-N]` 标记。预备请求中后续相同的图片改用引用，原始历史仍保留完整字节。可用于操作的截图和 URL 不参与去重。

```mermaid 投影只改变模型收到的请求，历史仍保留原始数据。
flowchart TD
    H[原始历史] --> P[媒体投影]
    P --> M[模型请求]
    H --> C[检查点]
```

::: danger 切换路由后重新授权
即使没调用 `with_media_projection`，媒体 URL 中的内嵌凭据、片段标识和需要供应商凭据的存储主机也会被拒绝。`ProviderFile` 先校验格式和来源，再由 `Arc<ProviderFileAuthorizer>` 核对路由、文件 ID 和 MIME 类型。未配置授权回调时拒绝发送。
:::

下一步：[按权限开放工具](./tools-and-connectors)。
