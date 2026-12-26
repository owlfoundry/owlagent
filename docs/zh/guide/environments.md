---
title: 多挂载环境与 EIP v1 执行
description: 在 OwlAgent 运行中绑定 Direct Local、Envd、Docker 或 E2B，限制执行资源的访问范围。
---

# 执行环境

读取两个目录下同名的 `notes.txt`，无需开放 Shell。基础版本已含 Direct Local。先创建下例中的两个目录，写入内容不同的同名文件，并为智能体注册 `EnvironmentCapability::default()`。宿主为两个挂载分别提供 `Arc<EnvironmentAuthority>`。

## 先选择挂载

```rust
use owlagent::harness::environment::{
    EnvironmentAuthority, EnvironmentBinding, EnvironmentMount,
    EnvironmentSource, MountCatalog, direct_local::LocalEnvironmentSource,
};
use std::sync::Arc;

fn local(alias: &str, root: &str, grant: Arc<EnvironmentAuthority>) -> EnvironmentMount {
    let source = Arc::new(LocalEnvironmentSource::new(root, root, None).unwrap());
    let descriptor = source.descriptor();
    EnvironmentMount {
        alias: alias.into(), working_directory: None,
        ceiling: descriptor.actions,
        binding: EnvironmentBinding {
            target: descriptor.target,
            configuration_revision: "local-v1".into(),
            authority_revision: "grant-v1".into(),
            authority: grant,
        },
        source,
    }
}

let mounts = MountCatalog::new([
    local("draft", "/srv/draft", draft_grant),
    local("review", "/srv/review", review_grant),
], Some("draft"))?;
let (bindings, controller) = bindings.bind_mounts(mounts);
```

调用 `file_read` 时，`{"path":"notes.txt"}` 读取 `draft` 中的文件，`{"alias":"review","path":"notes.txt"}` 读取 `review` 中的文件。只有一个挂载时会自动选中它。多个挂载未设默认项时，省略别名会失败。别名不存在时，即使其他挂载里有同名文件，也不会改读其他位置。

```mermaid 同一个相对路径，按选中挂载的工作目录解析。
flowchart TD
    F[notes.txt] -->|默认| D[draft]
    F -->|指定别名| R[review]
    D --> A["/srv/draft/notes.txt"]
    R --> B["/srv/review/notes.txt"]
```

用 `working_directory` 指定目标原生的绝对路径，可覆盖执行源的工作目录。挂载选定后才按目标系统的规则解析路径，例如 Windows 盘符路径。路径本身不能切换挂载。宿主可保留返回的控制器来调整挂载。

## 跨挂载复制

分别授予 `CopySource` 和 `CopyDestination`。将下列参数传给 `file_copy`，再用回执核对实际写入位置：

```json
{"src_alias":"draft","src":"notes.txt","dst_alias":"review","dst":"incoming.txt"}
```

两端省略别名时各自选择默认挂载。读取前先固定两端目标，写入前再次检查目标权限。`file_move` 只能在单个挂载内移动。

## 从挂载加载技能

`EnvironmentSkillSource` 用 `EnvironmentFileRef` 指定搜索根目录。列表为空时使用默认挂载下的 `.agents/skills`。假设宿主已独立核对文件的 SHA-256 摘要 `digest: [u8; 32]`：

```rust
use owlagent::harness::{
    environment::EnvironmentFileRef,
    run::{EnvironmentSkillSource, RequestContext},
};

let file = EnvironmentFileRef {
    alias: "draft".into(),
    path: "/srv/draft/.agents/skills/review/SKILL.md".into(),
};
let skills = EnvironmentSkillSource::new("files", vec![])
    .with_content_digest(file, digest);
let mut context = RequestContext::default();
context.environment_skills.push(Arc::new(skills));
let bindings = bindings.with_request_context(context);
```

仅登记过的技能文件才会出现在目录中。选中技能后，运行会核对挂载身份和内容摘要。

## 选择执行源

| 执行源       | 统一入口的 feature | 宿主绑定                                                                                                                     |
| ------------ | ------------------ | ---------------------------------------------------------------------------------------------------------------------------- |
| Direct Local | 基础能力           | 现有本地根目录、工作目录和可选的受支持 Shell；`LocalEnvironmentSource::new(root, cwd, None)` 可用于不启用 Shell 的文件测试。 |
| Envd         | `envd-client`      | EIP v1 端点、已获授权的 Session 和有明确范围的执行挂载。                                                                     |
| Docker       | `docker`           | 选定的端点和固定的现有容器。                                                                                                 |
| E2B          | `e2b`              | 帐号和固定的现有沙箱。                                                                                                       |

下一步：[经 Envd 连接浏览器](./browser-and-realtime)。
