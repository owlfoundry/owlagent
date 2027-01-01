---
title: 挂载本地、Docker、E2B 和 Envd 环境
description: 在 Rust 宿主中配置运行级挂载、按别名路由工具，并加载经过校验的 SKILL.md 文件。
---

# 环境和挂载

智能体可以通过同一套文件与 Shell 工具访问审阅目录、构建沙箱或多个工作区。构建智能体时注册 `EnvironmentCapability`，每次运行绑定对应的 `MountCatalog`。基础 SDK 支持本地挂载；远端执行源分别由 `docker`、`e2b` 或 `envd-client` 特性启用。

## 绑定本地工作区

`MountCatalog` 列出本次运行能访问的挂载，并可指定一个默认挂载。每个 `EnvironmentMount` 把别名和 `EnvironmentSource` 与工作目录、操作上限及 `EnvironmentBinding` 组合在一起。绑定记录精确目标、配置和授权版本，并通过回调审核每次使用。首次获准使用时，Harness 才打开执行源；宿主决定请求应拿到哪些执行源和权限。

下面的示例给现有草稿目录授予文件读取权限，并为另一个执行目录按需开启 Shell。Linux 示例用 `/bin/sh -c`；其他平台请换用相应的可执行文件和参数前缀。传入当前进程有权打开的绝对目录。

```rust
use owlagent::harness::environment::{
    Action, EnvironmentBinding, EnvironmentController, EnvironmentMount, EnvironmentSource,
    MountCatalog, Result,
    direct_local::{LocalEnvironmentSource, NativeShell},
};
use owlagent::{Agent, RunBindings};
use std::sync::Arc;

fn mount(alias: &str, source: Arc<dyn EnvironmentSource>, actions: &[Action]) -> EnvironmentMount {
    let descriptor = source.descriptor();
    let ceiling = descriptor
        .actions
        .into_iter()
        .filter(|action| actions.contains(action))
        .collect::<std::collections::BTreeSet<_>>();
    let grant = ceiling.clone();
    let target = descriptor.target;
    let expected = target.clone();
    EnvironmentMount {
        alias: alias.into(),
        working_directory: None,
        ceiling,
        binding: EnvironmentBinding {
            target,
            configuration_revision: "config-v1".into(),
            authority_revision: "grant-v1".into(),
            authority: Arc::new(move |request| {
                request.target == &expected && grant.contains(&request.action)
            }),
        },
        source,
    }
}

fn bind_local<'a>(
    bindings: RunBindings<'a>,
    draft: &str,
    worker: &str,
    enable_shell: bool,
) -> Result<(RunBindings<'a>, EnvironmentController)> {
    let draft = Arc::new(LocalEnvironmentSource::new(draft, draft, None)?);
    let shell = enable_shell.then(|| NativeShell {
        executable: "/bin/sh".into(),
        argv: vec!["-c".into()],
    });
    let worker = Arc::new(LocalEnvironmentSource::new(worker, worker, shell)?);
    let mut worker_actions = vec![Action::Stat, Action::Read, Action::List];
    if enable_shell {
        worker_actions.push(Action::Shell);
    }
    let catalog = MountCatalog::new(
        [
            mount(
                "draft",
                draft,
                &[Action::Stat, Action::Read, Action::List, Action::CopySource],
            ),
            mount("worker", worker, &worker_actions),
        ],
        Some("draft"),
    )?;
    Ok(bindings.bind_mounts(catalog))
}

fn agent() -> std::result::Result<Agent, owlagent::BuildError> {
    Agent::builder("workspace")
        .capability(owlagent::harness::environment::EnvironmentCapability::default())
        .build()
}
```

`bind_mounts` 返回绑定和 `EnvironmentController`。服务可以用控制器替换或卸载别名、更改默认挂载，以及收集清理问题。固定目录可以用 `bindings.with_mounts(catalog)`，不持有控制器，直接链式添加后续配置。用 `agent.run(input).host(bindings)` 发起运行，再通过[工具策略](./tools-and-connectors)控制可调用的操作。

本地根目录限定文件工具的访问范围，原生 Shell 使用宿主账号的系统权限。执行不受信任的命令时，选择具备所需文件系统和网络隔离措施的执行源。

在 POSIX 宿主上，`LocalEnvironmentSource` 在独立进程组中启动每条命令。清理阶段在保留根进程身份的前提下先发送 `TERM`，宽限期后对仍存续的进程组发送 `KILL`，并在进程组检查返回 `ESRCH` 时报告 `ProcessTreeCleanup::Verified`。若无法确认进程组已消失，则报告 `ProcessTreeCleanup::Failed` 并在释放或关闭时返回清理错误；不支持该进程组监管的平台在回收根进程后报告 `ProcessTreeCleanup::Unverified`。可通过 `EnvironmentCapability::default().with_shell_release_after(wait)` 调整运行时托管 Shell 释放至后台前的前台等待时长（默认 2 秒，下限 1 毫秒）。

Direct Local 默认使用 `FilesystemScope::Directory`。只有明确授权原生操作访问工作根目录之外的路径时，才给挂载设置 `FilesystemScope::Host`。`Environment::read` 和 `Environment::list` 接收 `ReadScope`：自动读取项目指引和目录结构使用 `Confined`，显式文档转换用 `Mount` 遵循挂载的范围。Shell 工作目录和自动技能发现始终受根目录限制。

## 路由读取与跨挂载复制

相对路径在选中挂载的工作目录下解析。在上例中，`file_read` 的 `{"path":"notes.txt"}` 使用 `draft`，而 `{"alias":"worker","path":"notes.txt"}` 选中 `worker`。只有一个挂载时，它就是默认挂载；存在多个挂载且没有默认项时，每次请求都要指定别名。指定未知别名会返回路由错误。

跨挂载复制在读取源文件前核对两端权限。要复制到审阅目录，可以将它挂载为 `review` 并授予 `CopyDestination`，同时给 `draft` 授予 `CopySource`。如果只允许复制部分内容，把权限限制到实际允许的源路径和目标路径。调用 `file_copy` 时带上两个别名：

```json
{"src_alias":"draft","src":"notes.txt","dst_alias":"review","dst":"incoming.txt"}
```

把返回的回执与运行的操作记录一起保存。目标写入结果不明确时，先检查原目标和操作回执，再决定是否重试。运行期间替换挂载时使用控制器的替换操作：已接纳操作沿用原目标，新操作按当前别名解析。

## 接入远端执行源

在 OwlAgent 之外准备计算资源，再用可信供应商证据构造执行源。复用上面的 `mount` 函数，仅授予租户所需的操作。Daemon socket、API 密钥和已认证载体都由宿主持有。

| 执行源与 Cargo 功能                     | 适用场景                                     | 证据与配置                                                                             |
| --------------------------------------- | -------------------------------------------- | -------------------------------------------------------------------------------------- |
| `DockerEnvironmentSource` · `docker`    | 已有 Docker Engine 容器                      | Daemon ID、完整容器 ID、由启动时间和镜像 ID 得出的代次，以及已获准的 `DockerEndpoint`  |
| `E2bEnvironmentSource` · `e2b`          | 已分配的托管沙箱                             | 沙箱域名和 ID、由 `startedAt` 和 `templateID` 得出的代次，以及持有凭据的 `E2bEndpoint` |
| `EnvdEnvironmentSource` · `envd-client` | 通过 EIP v1 协商文件、进程、端口或桌面的设备 | 固定的 `EnvdConfig`，以及提供已认证设备访问和获准会话恢复的回调                        |

下面的构造函数绑定三个已准备就绪的目标。Docker 和 E2B 的 `NativeShell` 及文件辅助程序路径指向远端环境中的可执行文件。Envd 通过 `EnvdConfig` 选择获准的 `shell_profile`；传给 `prepare` 的可选 key 标识之前保留的恢复范围，宿主应从设备和会话登记表中解析它。

```rust
use owlagent::harness::environment::{
    EnvironmentSource, Result, TargetEvidence,
    direct_local::NativeShell,
    docker::{DockerEndpoint, DockerEnvironmentSource},
    e2b::{E2bEndpoint, E2bEnvironmentSource},
    envd::{EnvdAccess, EnvdConfig, EnvdEnvironmentSource},
};
use owlagent::{BoxFuture, CancellationToken};
use std::{path::PathBuf, sync::Arc};

fn docker_source(
    target: TargetEvidence,
    endpoint: DockerEndpoint,
    shell: NativeShell,
    file_helper: PathBuf,
) -> Result<Arc<dyn EnvironmentSource>> {
    Ok(Arc::new(DockerEnvironmentSource::new(
        target,
        "/work",
        "/work",
        Some(shell),
        Some(file_helper),
        endpoint,
    )?))
}
fn e2b_source(
    target: TargetEvidence,
    endpoint: E2bEndpoint,
    shell: NativeShell,
    file_helper: PathBuf,
) -> Result<Arc<dyn EnvironmentSource>> {
    Ok(Arc::new(E2bEnvironmentSource::new(
        target,
        "/work",
        "/work",
        Some(shell),
        Some(file_helper),
        endpoint,
    )?))
}
fn envd_source(
    config: EnvdConfig,
    prepare: impl Fn(Option<String>, CancellationToken) -> BoxFuture<'static, Result<EnvdAccess>>
    + Send
    + Sync
    + 'static,
) -> Result<Arc<dyn EnvironmentSource>> {
    Ok(Arc::new(EnvdEnvironmentSource::new(
        config,
        Arc::new(prepare),
    )?))
}
```

Docker 和 E2B 要把供应商报告的身份信息传给各自的 `generation` 构造函数。重连后，验证当前身份再继续操作。如果执行归属已经变化，由宿主绑定新获准目标，并单独处理旧执行方的未结回执。

Envd 反向 WebSocket 对出站二进制传输施加背压（窗口初始为 2 个 64 KiB 批次，按实测 RTT 在 1 到 16 批次间动态调节），同时保证 Pong、取消与保活控制帧始终可发送。无在途 Ping 时，宿主在空闲 20 秒后发送保活 Ping；若最早的在途 Ping 在发送完成后 60 秒仍未收到 Pong，则关闭载体（与 Envd 浏览器隧道 60 秒心跳超时保持一致）。会话连接并获授权后，向 `ReadySession::update_egress` 传入 `EgressUpdateParams`，根据返回的 `EgressStatus` 确认当前生效的出站策略。

## 从挂载加载经验证的技能

技能以目录组织，入口是 `SKILL.md`。为 `EnvironmentSkillSource` 提供显式的挂载目录，并标记可信文件的摘要。摘要清单可来自已审阅的发布包或宿主验证过的制品。文件位于根目录的直接子目录中，并且出现在可信清单中，才会出现在技能列表；Harness 读取时会核对授权和摘要。

```rust
use owlagent::RunBindings;
use owlagent::harness::{
    environment::EnvironmentFileRef,
    run::{EnvironmentSkillSource, RequestContext},
};
use std::sync::Arc;

fn attach_skills(
    mut context: RequestContext,
    bindings: RunBindings<'_>,
    digest: [u8; 32],
) -> RunBindings<'_> {
    let root = EnvironmentFileRef {
        alias: "draft".into(),
        path: "/srv/draft/.agents/skills".into(),
    };
    let review = EnvironmentFileRef {
        alias: "draft".into(),
        path: "/srv/draft/.agents/skills/review/SKILL.md".into(),
    };
    let source = EnvironmentSkillSource::new("workspace-skills", vec![root])
        .with_content_digest(review, digest);
    context.environment_skills.push(Arc::new(source));
    bindings.with_request_context(context)
}
```

挂载 `/srv/draft` 时授予目录列出、状态查询和读取权限，再通过 `RunAuthority` 放行相应的技能来源和读取。替换挂载或发布新版本后，更新宿主摘要清单并交给新的运行。记录的别名和版本可以帮助排查选项为何过期。给挂载目标启用图形工具，请继续看[浏览器与实时会话](./browser-and-realtime)。
