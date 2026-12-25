---
title: 多挂载环境与 EIP v1 执行
description: 在 OwlAgent 运行中绑定 Direct Local、Envd、Docker 或 E2B，限制执行资源的访问范围。
---

# 执行环境

Environment 是单次运行可使用的执行挂载目录。注册 `EnvironmentTools` 将环境操作作为工具提供；构建 `MountCatalog`，按需指定默认别名，再调用 `RunBindings::with_environment`。宿主持有返回的控制器以调整挂载，运行内的资源通过绑定视图访问环境。

| 执行源       | 统一入口的 feature | 宿主绑定                                                                                                          |
| ------------ | ------------------ | ----------------------------------------------------------------------------------------------------------------- |
| Direct Local | 基础能力           | 现有本地根目录、工作目录和可选的受支持 Shell；`DirectLocal::new(root, cwd, None)` 可用于不启用 Shell 的文件测试。 |
| Envd         | `envd-client`      | EIP v1 端点、已获授权的 Session 和有明确范围的执行挂载。                                                          |
| Docker       | `docker`           | 选定的端点和固定的现有容器。                                                                                      |
| E2B          | `e2b`              | 帐号和固定的现有沙箱。                                                                                            |

每个挂载声明允许的操作与权限版本。先按显式别名或配置的默认值选择挂载，再按目标的原生路径规则解析参数。复合操作会固定目标及其规范化参数，审批时复核同一组目标。绑定成功后，实际可用的文件、进程、端口、计算机和剪贴板操作仍由能力描述符决定。读取当前描述符确认就绪情况。

## 远程执行证据

EIP v1 定义 Device、Session 生命周期，以及操作身份和结果证据。Device 隧道可以承载 [CDP](./browser-and-realtime)；传输重连与 Session 重接各有独立的生命周期。交付不确定时，用原操作身份和执行源提供的证据核对。Docker 或 E2B 的目标创建与替换由宿主管理，目标变化后应建立新绑定。

`full_host` 使用临时 Direct Local 挂载，在不启用 Shell 的情况下将一个获准读取的文件导入[对象目录](./memory-objects-media)。
