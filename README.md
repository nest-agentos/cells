# cells — NestOS 的单个智能节点

可选的 Linux davfs2 文件入口见 [WebDAV 配置、协议范围与恢复](doc/webdav.md)，配置示例见 [config.webdav.example.toml](config.webdav.example.toml)。默认关闭，保留原生文件 API。

cells 寓意蜂房中的单个巢室：将信息与 Agent 集成到 NestOS 的单个智能节点。每个 cells 节点连接设备上的文件、项目与执行环境，提供同步、受控访问和 AI harness 会话管理；多个节点共同构成 NestOS 的知识与智能协作网络。

服务源码：[cells](https://github.com/nest-agentos/cells)；统一客户端：[cells-driver](https://github.com/nest-agentos/cells-driver)，npm 包为 `@nestos/cells-driver`。

服务端目前支持 Linux（需要 `openat2`）；Web、Tauri 和 Node CLI 使用同一 HTTP 协议。服务启动时验证目录句柄能力，不支持时拒绝启动。

包名与可执行命令均为 `cells`，统一客户端为 `@nestos/cells-driver`；环境变量使用 `CELLS_*`，MCP 能力工具为 `cells_capabilities`，发现元数据键为 `itookit/cells`，资源 URI 使用 `cells://`。

节点功能已接入统一插件框架，可通过 `[plugins]` 分别开关文件接口、命令执行、同步、项目、Harness 和 MCP。未配置新开关时沿用原有行为。接口、装配顺序和独立验证见 [节点插件](doc/plugins.md)，配置见 [插件示例](config.plugins.example.toml)；可执行 `cells plugins check CONFIG [PLUGIN]` 校验全部或单个插件而不启动服务。

```bash
# 在本项目根目录执行（itookit monorepo 内即 tools/cells，作为 submodule）
cargo build --release
# 复制 config.example.toml，设置实际目录、监听地址和允许的 Web/Tauri Origin。
export CELLS_API_KEY='替换为至少24字节的API-Key'
target/release/cells                     # 自动读取 config.toml
target/release/cells /path/to/config.toml # 也可显式指定
```

文件模式配置一组认证凭据和一串导出目录；可额外启用外部 harness 控制：

```toml
listen = "127.0.0.1:8787"
allowed_origins = ["http://localhost:3000", "http://localhost:1420"]

api_key_env = "CELLS_API_KEY"      # 也可内联 api_key = "至少24字节"

[[exports]]
path = "/n/prj/x1"                   # 别名默认取目录名：x1

[[exports]]
path = "/srv/projects/demo"
access = "rw"                        # 默认 ro；rw 允许写入，不锁导出目录
```

`allowed_origins` 是 CORS 白名单，只决定「哪个网页的 JS 能读取响应」，不代替认证：`http://localhost:3000` 对应 Web 开发（`apps/web-app` 的 Vite 端口），`http://localhost:1420` 对应 Tauri 开发；打包后的 Tauri 用 `tauri://localhost`（Linux/macOS）或 `http://tauri.localhost`（Windows），生产 Web 填实际 https 域名。写 `["*"]` 放通所有源（仅限本机/受控环境），写 `[]` 则拒绝所有浏览器源；两种写法都不影响 CLI 与 curl。

配置文件统一使用 TOML。不传参数时，服务依次在**进程当前工作目录**和**可执行文件所在目录**查找 `config.toml`，取第一个存在的文件；显式参数优先。找不到配置文件时启动失败并列出已搜索路径。

默认只读。需要写入时，在对应 `[[exports]]` 增加 `access = "rw"`（不持有导出目录锁）。工作台添加挂载时再勾选允许写入；三层权限都允许才能修改。

启动时逐项显示实际打开的导出别名与 `ro/rw`、`read/write` 状态，`server.ready` 事件的 `exports` 数组提供相同信息，写权限同时核对目录能力和当前认证身份。此状态表示服务端导出权限；已注册项目及 NestOS 保存的客户端绑定还可限制为只读，修改导出配置不会自动提升已有项目权限。

已有项目可通过 `project_remount(projectId, revision, access, directory?)` 修改根权限，保留 ID、目录和原生会话。Cells 0.4.6 的 `projectRemountPaths: 1` 支持可选 `directory: {alias, path}`，将原项目绑定到新的 export 和相对目录。例如原来导出 `x1=/home/li/share/prj/x1`、项目 path 为空，改为 `prj=/home/li/share/prj` 后，重新绑定选择 `alias="prj", path="x1"`。新目标必须匹配已登记的实际目录身份；不创建空目录，也不能替换成其他项目目录。旧别名失效时，认证的原项目所有者可通过 `project_binding(projectId)` 读取修复所需的绑定与修订元数据，该查询不授予旧目录文件、执行或会话访问权。权限变更校验导出授权、原目录身份和版本，拒绝在途执行；提交后关闭旧项目 harness 与 watcher，使旧 revision 失效。读写根仍受额外挂载各自的授权限制，不修改导出配置。响应丢失时先读取项目核对结果；旧导出不可读时使用 `project_binding`。同一目标和权限的重复确认不增加 revision。NestOS 的“重新挂载…”弹窗可选择导出、相对目录与权限；成功后更新已有挂载和来源缓存，保留项目 ID 与会话关联。配置变更先在 Cells 重启后生效；正常重新绑定不要求重启 NestOS，其他窗口需刷新绑定。冻结的旧 revision 不再授权新操作。

### 文件 metadata 与目录挂载

旧 version-1 元数据库可能没有 `identity` 列。读取时兼容该布局且不改库；首次 metadata 写入在事务中补列并分配稳定身份，保留原有 metadata。迁移记录 `metadata.schema.upgraded`，SQLite 失败记录 `metadata.database.failed` 的安全错误类别，不记录正文。

可写目录注册为项目时，节点在实际项目根创建 `.nestos/meta.sqlite`，子目录项目也使用自己的存储边界。
注册、配置、重新挂载及启动恢复均维护项目名称和身份；注册信息按远端主体隔离，不代替授权目录。
已有 `.mindos/` 整目录改名保留文件；父范围中的 metadata 转入项目范围，文件稳定身份不变。
未注册项目的文件沿用 export 根存储，普通读取不创建数据库；只读项目不会创建目录。
同范围重命名维护记录；跨范围移动明确拒绝，避免遗失 metadata。取消注册保留项目 metadata。
`ro` 可以读取已有 metadata，但不能写入或创建数据库；`rw` 仍必须同时通过 export、认证身份与项目挂载授权。
这项能力不需要新增 TOML 开关，也不是只针对 AI Chat 的私有存储。

数据库 key 使用 **export 根内的规范来源相对路径**。例如实际文件 `/srv/work/docs/a.md`、export 根 `/srv/work`，
key 始终是 `docs/a.md`；客户端挂载 `/srv/work` 或其 `docs` 子目录、使用不同挂载别名，不会改变这个 key。
服务器先做项目路径授权及防穿越校验，再访问同一份远程 metadata，不能提交绝对宿主路径或跨项目查询。
通过节点执行的重命名/移动会维护子树的 metadata 路径，删除清理对应记录；正文替换保留同路径 metadata。
如果文件操作已完成但 metadata 维护失败，回执明确标记 `partial`；请核对远程实际路径和 metadata 后修复，不要把它当作“未发生”重发。
metadata 修改不会改变正文 revision，也不会使原本合法的正文条件保存失效。

`.nestos` 是保留目录，不经文件 API、列表或普通同步暴露；不能通过公开文件 API编辑其中的 SQLite。
迁移或备份项目时请同时保留 `.nestos`，不要当作临时缓存删除；停服务后一起复制，或使用 SQLite 的一致性备份方式。
仅复制正文不会迁移 AI 关联等自定义 metadata。不要为了同一棵目录的不同挂载层级重复配置重叠 export，
也不要手工编辑数据库或删除其 journal 文件。旧节点不声明 metadata 能力时，客户端明确拒绝写入，不在本地另存替代记录。

导出根目录只作为访问能力，不加生命周期 `flock`，多个可写能力可同时打开同一根。普通文件采用同目录暂存和原子重命名；创建使用 `RENAME_NOREPLACE`，条件替换只对当前目标 inode 做短暂协调并重验版本。锁不覆盖兄弟文件或祖先目录。SQLite 文件使用自身事务。非合作的外部进程仍可绕过这些协调，不能据此宣称跨 Bash、编辑器与 HTTP 的强事务。配置内仍拒绝重叠根与重复别名。服务支持 HTTP；公网部署在 TLS 反向代理之后。Origin 白名单只解决浏览器访问，不代替身份认证。用户名/密码使用 UTF-8 HTTP Basic，密码至少 8 字节：用户名取 `username`，未写时读环境变量 `FS_SERVER_USER`；密码取内联 `password` 或 `password_env` 指向的环境变量。Basic 凭据不加密，非可信本机网络应使用 HTTPS。推荐 `api_key` 或 `api_key_env`（至少 24 字节、不设置 `username`），使用 Bearer 认证；旧名称 `token`/`token_env` 仍兼容，但不能和对应新名称同时配置。API Key 与密码认证互斥；同时设置 `username` 与 `token`/`token_env` 会启动失败，避免看起来是 Basic 实际只收 Bearer。内联 secret 写在服务端配置文件中。API Key 按启动连接提示输出到 console，不放入结构化事件或 HTTP 响应；旧 Basic 密码不输出。

在“工具箱 → Cells”（技能前面）配置节点地址，例如 `http://127.0.0.1:8787`，填写 API Key 或用户名/密码并检查连接。NestOS 通过固定 HTTP API 发现节点和访问项目/Harness，不创建 Cells MCP 服务器条目。工作台新建远程项目选择 Cells 连接和 `/alias/path`；同一节点、账号与规范化路径复用既有项目，改名不移动目录。

连接配置、凭据和项目引用保存在独立 Cells 权威目录，重启从该目录恢复。旧 MCP Cells 记录经过服务器和授权身份校验后只迁移一次，迁入成功后清理旧条目。CLI 持久配置引用由 `NESTOS_REMOTE_<credentialRef中横线替换为下划线>` 环境变量解析。直接 `nestos fs` 使用 `FS_SERVER_USER` + `FS_SERVER_PASSWORD`；未设置用户名时兼容 `FS_SERVER_TOKEN`。

```bash
# 使用已构建的 CLI；也可以通过现有 CLI 开发入口运行。
node apps/cli/dist/cli.js fs list http://127.0.0.1:8787 docs
node apps/cli/dist/cli.js fs read http://127.0.0.1:8787 docs guide.md --out /tmp/guide.md
node apps/cli/dist/cli.js fs stat http://127.0.0.1:8787 docs guide.md
node apps/cli/dist/cli.js fs status http://127.0.0.1:8787 docs <operationId>
```

API：`GET /v1/exports`、`POST /v1/fs/:alias/stat`（`{paths}`）、`GET entries?path=`、`GET/PUT content?path=`、`POST mutate`（`{action: mkdir|rename|remove, path, to?}`）、`GET operations/:id`、`POST operations/:id/cancel`。路径均为别名内相对路径。PUT 必须有 `If-None-Match: *` 或强 `If-Match`，修改必须有 `X-Operation-Id`。重复 ID 返回 409；查询原 ID 获取结果，不重发内容。状态保留一小时，重启后未知。

每个请求独立完成，无 begin/end/commit 命令；分页以 `nextCursor: null` 结束。取消读取通过断开 fetch/响应流；修改通过取消端点和 deadline。提交后的取消不回滚。`committed` 表示原子命名空间替换可见，不承诺断电持久性或跨文件事务。

普通文件、SeqFile、受管命令及不同原生 Session 可并发执行，不再以节点级文件/执行互斥制造无关任务的 EBUSY。节点 FileGate 只登记关闭排空，项目拓扑变更由独立的项目生命周期门协调。文件仍校验路径、权限、条件版本及原子提交；SeqFile 使用 SQLite 事务和版本 CAS，两个持相同旧版本的写入只有一个可提交。原生命令直接写文件不受 HTTP 条件版本约束，不能视为跨入口强事务；任务使用独立工作树，共享 Git 更新仍需 Git 自身锁与版本核验。同一 Session 的命令顺序与原回执身份保持不变，未知清理结果仍封闭新准入。生命周期争用诊断支持多个持有者，并记录操作、会话、PID、关联请求与持有时长。


当前边界：上传最多 256 MiB；驱动完整读取默认 32 MiB；stat 每批 256 项；目录每页 512 项、单目录扫描上限 10 万项；全局最多 16 个文件工作槽。目录分页每页重新扫描，不是快照。非 UTF-8/特殊文件返回诊断；VFS 旧列表适配器遇到诊断会报不支持。禁止链接遍历和 `.itookit-upload-` 保留名称；可写启动时只恢复 SQLite 中登记的暂存文件，不递归扫描导出目录。路径必须是导出内相对路径：允许名称中的冒号（如 `2024:Q1.md`），拒绝盘符前缀（如 `C:/host`）。新建文件权限 0644、新建目录 0755；条件替换保留被替换文件的权限位。`remove` 当前仅支持文件和空目录；递归删除、append/patch、订阅和搜索端点未开放。外挂项目的 Agent 不装配本地 Shell/TTY，防止进程工具读到同名宿主目录。

### 上传暂存索引

“上传”指客户端保存远程文件、SeqFile 写入或同步内容落盘。正文暂存在目标文件同目录的 `.itookit-upload-<随机值>` 文件中，再通过原子重命名发布；SQLite 只保存文件位置和身份元数据，不保存正文。

每个可写导出在保留目录 `.itookit-upload-state/` 中维护小型 `uploads.sqlite` 责任索引，正文保留在目标目录暂存文件中。目录权限 0700、文件权限 0600，对远程文件接口隐藏并拒绝访问；只读导出和权限检查不创建索引。创建暂存文件前先取得该随机暂存身份的恢复租约并记录意图，创建后登记父目录和文件的设备号、inode。发布或取消后同步目录、删除记录并清理对应租约文件。第二个可写能力恢复时跳过仍有租约的上传，不锁整个导出。

启动恢复按主键每批读取 128 条未完成记录，只检查对应目录和暂存名称。已消失的暂存文件只删除记录，已发布目标保留；身份匹配的暂存文件清除后再删除记录。目录无法访问、移动或被替换，文件被替换、变成链接，或崩溃发生在创建文件后、登记文件身份前时，保留文件及记录，通过 `uploads.recovered` 的 `retained` 数量告警，不阻止其他目录提供服务。数据库损坏、权限错误或版本不兼容会拒绝可写启动，并保留错误码。

旧版本未登记的 `.itookit-upload-*` 文件保留，不为迁移执行全目录扫描。索引属于服务内部状态，应随导出一起保留；可将 `.itookit-upload-state/` 加入宿主仓库的忽略规则。

```bash
cargo test                                  # 本项目根目录
pnpm --filter @nestos/cells-driver test  # 在 itookit monorepo 内
```

驱动测试在 Linux 启动真实 Rust 服务，验证协议、条件保存和 VFS 适配；其他平台跳过该服务端集成测试。设计和验收边界见 [设计文档](../../doc/design/vfs-http-driver.md)。

包含远程来源的项目显示独立远程图标。服务断线时，仅关联项目的文件操作和新会话置灰禁用，已有会话仍可查看，其他项目继续可用；Settings 的重连入口保持可用。恢复连接后解除禁用。

## cells 增量接口

`GET /v1/capabilities` 需要认证，返回安装身份及文件/同步/进程/终端支持情况。可在配置顶层指定稳定的 `server_id = "my-agent-node"`；未配置时为启用执行的服务生成本次启动的随机节点标识（不保证跨重启不变）。命令执行默认开启，配置顶层 `execution = false` 可切换为纯文件服务。启用执行时，启动会验证 Linux bubblewrap、fd 挂载及 user namespace 支持，失败即退出。`sync.push` 在同步服务开启且健康时为 true，详细能力通过 `/v1/sync/capabilities` 查询；`terminal.pty` 仍为 false；普通命令不依赖工作区租约模块。

`.gitignore` 由 NestOS 客户端文件树处理，服务端列表与文件访问不自动过滤。


### Remote commands

NestOS 项目右键菜单选择“启用远程命令”后，File Tools 和 Bash 共用远端 `/workspace`；本机 Shell 不作为回退。命令只挂载认证身份允许的 export 子目录，环境不继承服务端凭据。需要 `/usr/bin/bwrap` 支持 `--bind-fd`、`--ro-bind-fd`、`--disable-userns`。以非特权用户运行；尚不提供 cgroup 资源配额或多租户加固。

`POST /v1/processes` 启动（serverId、epoch、requestId、command、args、cwd、mounts、timeoutMs），`GET /v1/processes/:epoch/:id` 查询，`POST .../cancel` 取消。epoch 来自 capabilities.processEpoch。mount 使用 `{ alias, path, at, access }`，path 为 alias 内相对路径，绝不接受宿主路径。重复 requestId 不再次执行；重启后旧 epoch 被拒绝。取消返回 running 时仍需查询，直到进程确已回收。

每条命令最多一个 rw export（其他 export 为 ro）；monitor 只保留目录能力，不持有导出目录锁。单命令、最长 300 秒、stdout/stderr 各 64 KiB，超出输出上限会取消。返回最终有界输出，尚无实时流或 PTY。最多保留 1024 条内存进程记录；容量达到上限时，将已确定结束的回执归档到当前 epoch 的私有 SQLite 临时磁盘库（2 MiB 缓存、主库上限 256 MiB），相同 identity/requestId 继续查询原结果，不能重新执行。running/unknown 不归档，全部为未结算进程时返回 PROCESS_LIMIT；归档故障返回 PROCESS_RECEIPT_STORAGE_FAILED，保留原身份且拒绝新准入。重启更换 epoch，不提供旧结果续接。

命令、普通文件读写及不同原生会话共享生命周期登记，彼此不因节点级内容互斥返回 EBUSY。节点 FileGate 只用于关闭排空；配置、重挂载及移除使用项目自己的生命周期门，文件响应和后台工作持有相应项目许可。同步修改按绑定协调，不排斥整个项目或节点。这是生命周期边界，不是跨入口数据事务。同一文件的条件替换、SeqFile SQLite 事务以及同一原生会话的变更单独协调。命令可能改写任意工作区文件，回收后保守失效旧 revision；外部写入不能获得跨入口强 CAS 保证。诊断保留 operationId、requestId、会话、PID、具体失败分类和耗时，不记录参数或正文。unknown 查询原回执，不自动重放。

验收：`CELLS_PROCESS_TEST=1 cargo test`（要求可创建 Linux user/PID/network namespace）。

## 项目多端同步

同步存储、配置、管理员备份恢复与 HTTP 协议见 [单节点同步存储](doc/sync.md)。纯同步实例可使用 [config.sync.example.toml](config.sync.example.toml)，无需配置 export；sync.root 不存在或为空时首次启动自动初始化，也可先用 `cells sync init CONFIG` 显式初始化。同步库与 export 使用独立目录，不自动发布工作目录的变化。

## 代码结构

依赖只向下：`http` 依赖领域模块，领域模块依赖 `core`；策略与机制分开放在不同文件里。

| 目录 | 职责 |
| --- | --- |
| `core/` | 认证、日志、错误、标识符、文件门闩、线程预算与分页机制 |
| `cli/`、`admin/`、`config/` | 部署配置、本地管理及旧格式适配 |
| `app/` | 共享宿主 State 与通用插件生命周期；业务状态通过 Services 注册 |
| `plugin/common/` | 插件与配置接口、依赖图、服务容器、协议聚合、租约机制及共享测试 |
| `plugin/catalog.rs` | 产品默认插件目录与兼容装配 |
| `plugin/files/` | 目录能力、文件操作账本、HTTP 文件接口和配置 |
| `plugin/process/` | 命令准入、沙箱、进程监管和 HTTP |
| `plugin/sync/` | 同步存储、维护、传输和同步工具契约 |
| `plugin/projects/` | 项目目录、授权、目录同步集成和项目工具 |
| `plugin/harness/` | 会话状态与工具；drivers/ 包含 Codex、Claude、DSH |
| `plugin/mcp/` | 仅对 Agent scope 开放的 MCP 会话通道 |
| `http/` | 共享认证、CORS、缓存策略、范围读取与宿主能力发现 |

策略与机制的分界举例：`fs::path` 决定「什么路径合法」，`fs::export` 决定「如何用 `openat2` 打开」；`process::policy` 决定「哪些挂载被授权」，`process::sandbox` 决定「如何拼装 bwrap 参数」；`workspace::lease` 管租约状态机，`workspace::journal` 管 `write → fsync → rename → fsync` 的持久化与故障分级；`operations` 管收据语义，handler 只负责解析与转发。

进程退出分两级：先停止接收命令、请在工作中的操作停止并等待文件门排空（5 秒），再给已打开的连接 5 秒自行结束，避免慢速下载无限拖住 Ctrl-C。

测试按功能放在 `src/plugin/<id>/tests/`，通用框架和共享脚手架位于 `src/plugin/common/tests/`。Cargo test target 名称保留，支持 `cargo test --test contributions`、`cargo test --test sync` 等独立验证。

## 日志

启动首先在终端打印 `cells <版本号>`，配置或初始化失败时也能看到运行版本。`--version` / `-V` 只打印版本并退出，不读取配置或启动服务。日志初始化后先记录 `server.starting`（version、config、logFile），就绪时 `server.ready` 继续记录相同版本，启动失败事件也带版本。正常启动事件遵循 `log_level`（info 及以上详细级别可见）。

顶层 `log_level = "info"` 为默认值，可设 `trace/debug/info/warn/error/off`。服务事件同时输出到 stderr 和配置文件所在目录下的 `logs/cells-<启动时间>-<PID>.jsonl`；启动终端打印绝对日志路径，`server.ready` 也记录版本和路径。以配置路径示例 `tools/<config>.toml` 启动时，默认目录为 `tools/logs/`。启动提示和 API Key 等终端文本不复制到文件，文件只接收结构化事件。

默认单文件 10 MiB，按完整记录轮转为 `.jsonl.1` 至 `.jsonl.4`，每次启动最多保留 5 份（包含当前文件）。同一日志目录跨重启默认共用 128 MiB 预算。启动和轮转时按最后修改时间淘汰最旧的已关闭日志，每个写入进程预留一个日志文件的空间。共享目录的实例须使用相同的大小限制。超单文件上限的记录完整写入 stderr。日志文件权限为 `0600`，新建目录为 `0700`。事件直接写入文件，不逐条 `fsync`；日志初始化失败时启动报错，运行中写入失败则提示终端并继续 stderr 日志。

文件批量元数据失败记录 `files.stat.failed`，阶段区分 `authorize-path`、`prepare-source` 和 `source-stat`，包含数量、状态、错误码及耗时；插件路径策略失败另记 `files.authorization.failed` 的插件 ID。未分类系统 I/O 错误通过 `storage.io.failed` 保留 errno、错误类别和源码位置，沿用请求追踪。以上记录不包含实际文件路径、请求参数或原始异常正文，不能据 HTTP 500 单独推断网络故障。

可选配置（相对目录以配置文件所在目录为基准，绝对目录也支持）：

```toml
[logging]
directory = "logs"
max_file_bytes = 10485760
retained_files = 5
max_total_bytes = 134217728
```

事件使用 JSON 行；每行首先输出带毫秒和 `Z` 的 UTC `time`，再输出 level、event、fields，末尾保留 Unix 毫秒 `timeMs` 供程序处理。例如 `{"time":"2026-10-08T05:44:42.034Z","level":"info","event":"server.ready","fields":{"address":"127.0.0.1:8787"},"timeMs":1791438282034}`。日志时间固定为 UTC，与运行机器的本地时区无关；浏览器按本地时区转换并显示实际 UTC 偏移。sync.diagnostics 是每分钟的调试性能汇总，仅在 debug/trace 下输出；普通运行保持 info 即可。

- debug：文件变更/命令准入；info：启动就绪、变更提交、命令启动与成功结束、取消和关闭。
- warn/error：认证拒绝、HTTP 错误、命令非零退出、超时、启动或清理失败；保留操作/请求 ID、状态和退出码。
- Codex 子代理按原生派生关系投影 `subagent.parentSessionId`、`nickname` 和授权范围内的当前 `parentTitle`。列表只批量按 ID 读取父会话摘要，详情复用相同解析；标题搜索也匹配父标题和昵称。私有 `.cells-session-titles.sqlite` 随读取增量建立子会话到父会话的索引，旧索引自动建表。父标题从原生目录及标题索引实时读取，原生名称和分叉关系保持独立。
- 原生 Codex RPC 失败输出 `harness.native.failed`：method、rpcCode、稳定 code、durationMs，以及 sessionId、profileId、projectId、ownerId、processId、childPid、nativeRpcId；来自修改操作时携带原 requestId/operationId 和 epoch。字段缺失保持 null，不记录原生错误全文、输入、路径或凭据。`harness.operation.started/completed` 记录修改执行及持久回执的 committed/not-committed/unknown；`harness.native.completed` 记录原生线程创建、恢复和归档等成功。`harness.native.started/stopping/stopped` 记录子进程生命周期、停止原因、回收结果及退出码；子进程终止不证明外部写入者释放锁。`HARNESS_SESSION_BUSY` 表示其他原生实例持有会话写入锁；`HARNESS_INVALID_PARAMS` 对应 -32602，其他未识别原生错误保留 `HARNESS_RPC_ERROR`。读取历史成功不代表能恢复写入。
- Codex 后台可能在客户端离开后继续保留会话；写锁不证明某个前台客户端仍在使用，持久化 source 字段也不能识别当前锁持有者。锁拒绝后保留输入，不删除锁文件或强制并发写入。
- `harness_session_info` 与会话历史返回可选 `session.writerLock`，这是独立于历史占用错误的只读 Linux 锁检查：`status=held/not-held/unknown`、`checkedAt`、持有者 `owner.pid/uid/processStartedAt`，可选 `lockFileModifiedAt` 和安全错误码。锁文件设备号与 inode 对照 `/proc/locks` 的实际 FLOCK WRITE，复查持有者变化；文件存在不代表被锁，准确取得锁的时间无法获知，`acquiredAt=null`，不得拿文件修改或进程启动时间代替。旧观察不证明当前占用，失败指令仍须用户重新提交。`harness.writer_lock.observed` 保留操作身份、会话、阶段、结果、PID/UID、错误码及耗时，不输出物理路径、命令行或正文；权限不足、锁表超限和检查变化返回 unknown，不阻断普通会话读取。
- 原生执行记录 `harness.turn.started/completed/failed`，流错误记录 `harness.stream.error`。保留 sessionId、turnId、状态、重试标记及原生提供的错误类别/HTTP 状态码；不复制消息、工具内容或原生错误正文。可与 `http.failed` 的路径、状态和时间对照，区分任务失败与文件接口繁忙。
- 普通读取、stat、目录列表、能力查询及状态轮询成功时始终静默，包括 trace/debug。读取错误输出 `http.failed`。
- 不输出 Authorization、口令、请求正文、命令正文或文件内容；命令输出仅记录字节数。进程结束记录是回收后的结果，HTTP 断线不冒充操作已取消。


## SQLite SeqFile

推荐使用 `POST /v1/fs/:alias/seq/query`，请求 `{path,selection}`。selection 为 `{keys:[...]}`（最多256个）或 `{prefix?,after?,limit?}`（默认100、最多1000），可带 `expectedRevision`。响应 `{revision,entries:[{key,value}],next}`；后续页带原 revision，变更时返回 ECONFLICT。prefix 按字面主键范围查询，不解释 `%`/`_`。只读取请求记录，不下载整个 SQLite。旧 `/seq/snapshot` 保留为兼容入口，最多1000条和16 MiB，超限返回 SEQ_RESPONSE_LIMIT。

`POST /v1/fs/:alias/seq/transaction` 使用 `X-Operation-Id`，请求 `{path,expectedRevision,changes}`；变更项为 `{action:"set",key,value}` 或 `{action:"delete",key}`。创建 revision 为 null，已有数据库必须带当前 revision。已有数据库以原生 SQLite 事务原地更新，使用 FULL 同步和回滚日志；仅首次创建原子发布文件。不接受任意 SQL，无跨文件事务。数据库总大小不受原来的16 MiB整文件限制；每批最多256项、key最多1024字节、响应最多16 MiB，Seq路由请求体最多8 MiB。capability 的 `files.seq.query/nativeTransactions/bodies` 声明新能力。

`POST /v1/fs/:alias/seq/body` 接收 `{path,sha256}` 读取正文（缺失为 `{text:null}`）；`POST /v1/fs/:alias/seq/body/put` 使用修改回执协议，接收 `{path,sha256,text}`，正文最多1 MiB UTF-8，摘要必须匹配。正文保存在 `<path>.assets/<sha256>.json`，同摘要不可变，只能在同一授权范围内访问。先保存并核验正文，再事务提交引用；无引用文件暂不自动删除，备份必须包含正文目录。看板适配在超过8 KiB时使用此能力。

读缺失库不创建文件，父目录需提前准备；只读export拒绝修改。写入文件必须由当前进程用户所有、仅一条硬链接且非组/其他用户可写，数据库和旁路日志拒绝符号链接。路径通过目录描述符约束，`.nestos` 是节点保留目录，普通SeqFile应使用其他授权路径。更新只协调该文件，SQLite 事务取得写入权后重验条件版本；提交后再返回新版本。外部不遵守 SQLite/文件协调协议的写者不在条件更新保证内。unknown 查询原操作回执，不自动重放；提交错误不伪装为确认未提交。通过普通文件接口下载 SQLite `.seq` 会生成一致的 SQLite backup，保证流式读取期间后续事务不会改变已返回快照；只有此显式下载才复制整库。

## 原生 harness 控制中心（MCP 2.0）

### Harness 插件扩展

`harness_operation` 按原 epoch/requestId 查询回执。当前 epoch 内尚未准入的请求返回 `not-committed` / `HARNESS_REQUEST_NOT_STARTED`，并原子保留拒绝记录，使迟到的同 ID 修改无法执行。已准入请求沿用原回执，执行中仍为 unknown。

回执账本与原生运行时独立：项目回执按稳定 owner、projectId 和规范 profileId 隔离，不按目录 revision 或 readOnly 分库。重新挂载、配置失败及空闲回收不会删除回执；查询核对当前主体与项目授权，允许查询原 revision 的操作，但不允许借此执行过期授权下的新请求。同一 requestId 更换正文仍拒绝。

账本使用当前服务 epoch 内的私有 SQLite 临时库，数据库缓存预算 2 MiB、主库上限 256 MiB；不再按已完成操作的累计条数拒写。1024 项限制改为整个 harness 服务正在执行的修改操作数，执行收尾后归还名额；回执查询不占执行名额。数据库满或存储故障不清除防重身份；返回 `HARNESS_RECEIPT_STORAGE` / unknown，已准入操作保留未知记录，不能重发。临时库不提供跨服务重启恢复：新进程使用新 epoch，旧 epoch 继续拒绝，不能从缺失记录推断旧执行结果。

服务使用编译时注册的 `HarnessPlugin` / `HarnessPlugins` 插件接口。默认注册 Codex、Claude Code 和 DSH；`kind` 由注册表识别，未注册插件在启动验证时拒绝。插件负责原生协议、会话存储读取、进程初始化及统一会话/事件/交互格式，公共服务负责 epoch/requestId、回执、串行修改、项目授权、实例缓存和关闭。项目 launcher 接收插件指定的启动参数，不再固定 Codex 参数。

新增实现可通过 `HarnessPlugins::register` 注册，使用 `State::from_config_with_plugins` 装配；标准二进制的内置插件在注册表默认实现中声明。普通实例与项目实例都通过同一个插件工厂创建，项目实例接收 `ProjectRuntime` 并使用共同目录授权及 launcher。插件是可信的进程内代码，当前不支持动态库加载或外部插件自动发现。Claude Code 使用 SDK 协议；DSH 使用与 dsht 相同的 Remote HTTP/WebSocket 协议，配置未知 kind 仍会拒绝启动。

### DeepSeek Harness（DSH）

`kind = "dsh"` 适配 DSH 0.2.0-rc.2 的 `web` profile，协议依据 `deepseek-harness/tui/src/transport/` 及宿主 Session Controller。示例见 [config.dsh.example.toml](config.dsh.example.toml)。无需安装 dsht；Rust 驱动直接交换登录 cookie、调用 HTTP Remote 方法并读取 WebSocket mux，不解析 TUI 屏幕。

已有多身份服务可将 [profiles/dsh.example.toml](profiles/dsh.example.toml) 追加到现有配置，替换实际 command/home，并绑定已有 `principal_id`。`home` 应指向原来的 DSH_HOME；新建空目录不会带入历史会话。0.3.3 的项目列表通过 ProjectRuntime 校验原生 workspace 的物理路径，兼容既有物理目录与 `/projects/<id>` 虚拟路径，并继续拒绝项目之外的会话。配置及二进制更新后重启 cells，再在客户端刷新 MCP 能力；不需要复制历史或重建项目。

默认 profile ID 使用 `codex`、`dsh` 等类型名；Codex 追加式模板见 [profiles/codex.example.toml](profiles/codex.example.toml)。改名可配置 `aliases = ["codex-main"]` 保留旧引用，发现列表仅返回新 ID 及 aliases 元数据。服务先将别名解析为规范 ID，再校验主体权限、选择项目实例及处理回执；旧名称和新名称共享同一实例，不创建重复会话或额外控制进程。别名必须是有效且全局唯一的 profile 标识，不能覆盖其他 profile 或别名。

0.3.4 的 DSH 项目启动保留授权目录的原物理路径作为兼容别名。只有虚拟路径时，DSH 原生 workspace 会将无法规范化原 cwd 的历史成员过滤为空，即使 session/list 已读到原日志。通用 `ProjectRuntime.prepare_with_source_paths` 从已固定身份的挂载生成等权别名，保留根和嵌套挂载的读写限制，不开放父目录或其他 export；别名再次经过通用目标与权限校验，不允许遮蔽 /tmp 等运行时目录。普通进程与其他驱动的默认命名空间不变，DSH 不绕过成员关系检查。

0.4.2 为 DSH 历史中的完整 turn 增加派生的终态与可选 submissionEvidence（version=1、requestId、promptSha256、起止 seq）。证据只来自同一有界历史页的连续事件、完整 turn/start/end 和唯一原生用户输入；分页截断、事件缺口、替换或多输入不提供单次提交证明。不持久化另一份状态、不启动或接管原生会话；客户端还必须与原已接纳队列的身份和输入摘要匹配，才能结算旧 turn。

0.4.1 修复 DSH 真实事件的 turn 关联：`user/message` 只携带消息身份、内容和来源，不要求额外 `turn` 字段；适配器在同一连续事件流中用已核对 requestId/内容的用户消息关联前面的 `turn/start`，再按对应 `turn/end` 确认完成。已关闭的 turn 不用于后续提交，正文相似、原生 idle 或助手输出均不能代替完成确认。测试替身使用相同原生消息形状；否则会出现回复已完成但活动 turn、项目执行租约和命令队列一直未释放。运行中的 node 必须更新至此修复版本，更新 httpd 本身不会改变原生适配器。

0.3.5 的历史投影使用持久事件中的原生 turn 编号，不再将不同轮次合并；分页从轮次中间开始也保持相同身份。实时流仍沿用当前提交的 requestId。DSH 会话额外返回可选 archiveAllowed，允许客户端显示空闲但未附着会话的归档操作；不以 owned 推测原生管理权限，归档提交仍再次核验原生运行状态与目录授权。

默认托管模式显式配置 `command`；`home` 默认是运行 Cells 的有效系统用户的 `~/.dsh`，也可显式指定已存在的本机私有目录（DSH_HOME），由 cells 延迟启动 `dsh --patch <临时传输配置> --profile web --no-open --host 127.0.0.1 --port 0`，读取 readiness URL 后在内存交换 cookie。临时 overlay 在私有 home 内使用 0600 权限，固定回环地址、随机端口、readiness 输出及禁止打开浏览器，避免用户 profile 的固定绑定覆盖启动参数；进程回收后删除 overlay。请先在该 home 完成 DSH profile 初始化、模型与凭据配置；启动超时默认 120 秒。项目模式 `projects = true` 使用共同 ProjectRuntime/launcher、目录 grants 与文件活动租约；`[projects].network = true` 允许本机控制连接和模型网络。DSH 应安装在沙箱可访问的系统目录；源码开发启动器可能引用沙箱外路径，不能直接当作可部署命令。

已有服务模式设置 `[harnesses.dsh].url`（仅 HTTP(S) origin）及 `token_env`，令牌只在服务端环境解析。该模式必须使用显式 legacy workspaces、`projects = false`，且不能用于多身份项目运行时；已有 DSH 的工具权限由它自己的配置决定。不会结束已有服务进程。DSH 服务需允许该 URL 的 Host；HTTP(S) 与 WS(S) 均使用同一 origin 和 cookie。

支持会话列表、历史分页、新建、继续、流式文本/推理、工具摘要、审批/问题回复、中断、重命名及归档。所有变更复用通用 epoch/requestId 回执；原生新建也携带确定性的会话 ID。HTTP 只等提交回执，模型执行由后台流推进；不同会话不共享模型等待锁。默认最多 64 个附着会话、128 个在途 HTTP 请求；WS 队列和重放缓冲有界。网络超时或无法确认的原生错误保持 unknown，不自动重发 prompt。

普通输入的回执为 unknown 时，`harness_operation` 可向仍存活的原驱动读取接纳证据：原生 `user/message` 必须有匹配的 `source.kind=user`、`source.rpcId`、turn 编号与冻结文字摘要。身份或输入不一致不会确认，输入冲突返回 `DSH_PROMPT_EVIDENCE_MISMATCH`。证据先写回同一 epoch 回执库，再解除接纳占用；迟到超时/拒绝不能覆盖已确认回执或清理正在运行的新旧轮次。查询不会初始化新驱动、resume 或重新发送输入；项目模式按相同主体/项目/profile 回执作用域查找既有实例，兼容观察模式变化。

拥有明确原生消息身份后才绑定本次 turn；外部 turn 的内容使用其原生身份，不提前完成本次调用。尚未识别输入时取消返回 `DSH_TURN_NOT_IDENTIFIED`，不会发送宽泛的会话级 cancel。取消回执未核对时保留独立控制占用，后续写入返回 `DSH_CONTROL_RESULT_PENDING`；成功取消提交与真实终态分开，原生正常完成不会被请求意图改写为 cancelled。原生服务的外部写入和条件取消仍受其能力限制，本地校验不提供远端 CAS。

容量不足时，仅回收已经观察到终态、没有借用中的控制操作、待审批、活动 turn 或未核对命令的观察订阅。先等待订阅任务退出，确认后才释放槽位；无可回收对象返回 `DSH_SESSION_LIMIT`，退出未确认返回 `DSH_SESSION_CLEANUP_PENDING` 并继续计入容量。新建后尚未执行的会话保留槽位，避免创建与首次发送之间被回收。回收不调用原生 cancel/archive，不删除历史、操作回执或上下文身份，也不代表 DSH 原生会话或工作区已被销毁。

回收后目录返回 `owned=false`，新一轮需要恢复同一个 sessionId。客户端的队列派发准备会先 inspect，再按需 resume；读取历史不会自动恢复所有权。命令结果未知时返回 `DSH_COMMAND_RESULT_PENDING` 拒绝新的写入，状态查询仍可用；不能因界面已显示 idle 就清掉未知操作。容量日志包含操作身份、阶段、耗时、活动轮次/未确认命令/待交互数量，不记录输入或原生错误正文。DSH 的实时 requestId 与原生历史 turn 编号的完整持久映射仍需补齐，本次回收不提供跨事件缺口的完整恢复保证。

暂不声明 fork、永久删除、取消归档、附件或用量计价能力；这些操作由能力描述隐藏。断线后该驱动实例拒绝继续写入，重启 cells 后可显式继续原生持久会话；不会自动重放未知操作。托管实例退出时回收其进程组，活动结果不明时按共同文件门闩机制拒绝继续访问。日志复用 cells JSONL，记录生命周期与安全的 DSH 错误代码，不输出 URL 令牌、cookie、prompt 或原生错误正文。

命令目录与模型目录的读取失败不代表原生执行结果未知。Harness 服务在调用执行端口前保留明确的未派发依据；DSH 的新 `HarnessDriver.execute_checked` 还区分适配器内部预检与实际修改请求。能够证明未派发时，沿原回执保存 `outcome=not-committed`、原安全错误码、`stage=prepare` 和 `executionStarted=false`；队列保留失败条目，显式重试才分配新 attemptId。旧插件的默认实现保守视为已派发，不根据错误码推测未发送。模型目录读取在取得 prompt 占用之前完成；`selectModel` 或 `commands/execute` 一旦可能已发出，EIO/超时仍保持 unknown 和原占用，不能以“没有 prompt”推断修改未发生。回执持久化失败仍返回 unknown，不能用未派发内存事实绕过原回执核对。

DSH 串行命令使用独立的 `harnesses.dsh.command_timeout_ms`，默认 600000 ms，可配置范围 100–1800000 ms；普通查询继续使用 `request_timeout_ms`，默认 25000 ms。外层服务在 25 秒内未完成时仍可返回 unknown，但不会取消已派发的原命令工作者。原生 HTTP 响应须匹配原 rpcId；迟到的正常响应继续保存到原 epoch/requestId 回执，不重发命令。原生等待本身超时、连接断开或响应身份不符仍保持 unknown。

命令占用携带原 operationId，并保留已取得的完整规范化响应直到共享回执持久确认。回执写入失败时，`harness_operation` 可从同一存活驱动读取原响应，写回既有回执库，再解除占用及项目运行所有权。unknown、错误 requestId、不同原生结果以及迟到的旧回执均不能解除当前占用；成功响应不能被 not-committed 回执覆盖。独立状态查询不等待长命令；后续修改继续被 `DSH_COMMAND_RESULT_PENDING` 阻止。

服务的既有修改串行锁覆盖原生派发、回执持久化及驱动收尾确认；排在仍执行的原命令后的修改先等待该锁，不能在原结果保存之前取得执行权。原工作者已退出但其回执仍未知时，DSH 原操作占用继续拒绝冲突修改；查询和精确回应／取消仍走各自原有独立通道。

DSH 0.2.0-rc.2 的 `command/run.source` 只有 `kind=user`，原生 `commandId` 由其执行器生成，未携带调用方 requestId；真正丢失原生执行回复后，仍不能按名称、参数或相近时间猜测关联。上述原 HTTP 响应保留不提供跨原生断线、节点 epoch 或历史事件缺口的完整身份恢复，观察订阅回收也不解决该限制。

### 原生命令的大输出

对于声明 `slashCommands` 的驱动，公共服务通过 `harness_profiles` 发布 `capabilities.commandOutputs=true` 并提供产物读取。客户端在每次 `harness_command` 或 `harness_operation` 请求显式传 `outputMode="reference"` 才启用引用投影。命令输出超过 64 KiB UTF-8 时，公开回执返回不超过该上限、按字符边界截取的 `result.output` 预览，并附 `result.outputRef={version:1,epoch,requestId,bytes,sha256,mimeType:"text/plain"}`。失败标志、commandId 和实际终态保持原值，小输出沿用原格式。

省略 outputMode 保持完整原输出，兼容不识别 outputRef 的旧客户端；其他 outputMode 值明确拒绝。该字段仅影响对外展示，不发送给原生执行，也不计入 harness_command 的执行 fingerprint。同一 requestId 可在完整与引用模式之间核对或重试，不重放命令；其他修改操作的参数与摘要规则不变。两种模式都移除内部摘要元数据，旧客户端不会看到私有 `_commandOutput`。

完整原文继续存入同一 ReceiptScope 的原 `result.output`；既有事务同时保存私有字节数和摘要元数据，公开回执不暴露该内部字段。驱动的 `operation_settled` 收到完整原结果，不能用预览代替，否则 DSH 的原生结果相等核对会失效。原回执不可被迟到工作者覆盖，产物读取失败也不修改执行回执。

只读 `harness_command_output` 接收 `profileId/requestId/epoch/sha256/bytes/offset/limit`，项目作用域仍携带 `projectId/revision` 及可选 `readOnly`。`limit` 范围 1–65536 字节，返回 `{ref,offset,data,nextOffset}`，其中 data 是规范 base64，nextOffset 为下一字节位置或 null。字节块可能从 UTF-8 字符中间开始；客户端必须合并字节或使用流式解码，完整读取后核对总字节数和 SHA-256。offset 等于总长度时返回空块及 null。

读取严格核对当前授权作用域、项目修订、epoch、原回执 ID、摘要、字节数及范围，不接受本地路径或临时 URL。它直接查找现有回执，不为缺失 ID 创建 not-committed fence，也不创建原生驱动、恢复会话、取得 writer 或授予控制权。原项目驱动已关闭时仍可在该 epoch 读取已保存结果；其他项目或 profile 不能复用同一个 requestId 获取正文。

保留期仍是原节点 epoch 的私有临时 SQLite；重启后旧引用明确失效，不冒充永久历史或已导入宿主 Artifact。新记录在提交时计算一次摘要，分页仍会读取、解析原 receipt JSON；旧记录缺少摘要元数据时按实际正文计算。当前 DSH 原生传输的 8 MiB 响应上限仍有效，这不是无限大小或跨重启输出存储。

0.3.1 的真实连接验收使用已发布 piagent-driver@0.2.0 → MCP → Rust DSH 驱动 → DSH 0.2.0-rc.2 → DeepSeek `deepseek-v4-flash`。验证新建、跨轮记忆、4 会话同时执行和流式增量隔离；SIGTERM 后托管 DSH 被回收，重启后继续原有会话仍保留上下文。共 10 个模型 turn 成功并持久记录 usage，测试会话全部归档。永久删除实际返回 ECAPABILITY 且保留会话，不计作删除成功。验收发现并修复用户绑定覆盖 CLI、新建 DTO 缺少 nullable updatedAt、SIGTERM 遗留原生写锁三个问题。

节点处理 SIGINT 和 SIGTERM，先 fence 并回收所有托管 harness，再关闭文件与连接；DSH、Codex 和 Claude 共用这一关闭入口。已有外部 DSH 进程不归节点管理，不随节点停止。

启动时（日志级别 info 或更详细）输出可复制的 MCP endpoint、serverId、认证方式、凭据来源及实际 API Key；旧 Basic 配置只显示用户名和密码来源。监听通配地址时另外尝试显示默认路由的本机 IP 候选；多网卡、容器、NAT 或代理场景仍需填写客户端实际可达地址。该探测不发送 UDP 数据包，也不发现公网地址。

认证使用每请求的 HTTP Basic 或 Bearer，没有 cookie 登录会话和自动到期时间；配置凭据不变时，服务重启后仍有效。itookit 的 cells 项目绑定支持标准 MCP API Key（Bearer）和旧 Basic 配置；API Key 使用 MCP 既有存储，驱动运行时只保留内存副本。API Key 不写入项目挂载记录，MCP 导出仍移除 API Key。

使用 [config.harness.example.toml](config.harness.example.toml) 配置。`harnesses` 缺省为空，不启动或访问 Codex；每个 profile 设置授权 workspace；省略 home 时使用运行 Cells 的有效系统用户的 ~/.codex，显式 home 仍须为已存在的本机绝对目录。运行 cells 的系统用户需已有 Codex 登录状态及已安装的 CLI。当前用户的 home 由 Cells 所在机器的有效系统账号解析，不使用 httpd 的 home；显式 TOML 路径不展开 `~`。不读取其他用户的 home，不把 auth.json 等密钥文件作为会话返回。

`execution = false` 关闭原有 shell 服务，但仍可启用 harness；无需 exports 即可仅运行控制中心。workspace 必须与 exclusive rw exports 分离（启动时拒绝重叠），可用 ro export 浏览相同目录。`server_id` 可设置稳定服务身份。

Web/Tauri 在工具箱 Cells 配置并检查连接后，通过远程项目工作台访问 Harness。支持 profile/workspace、新建、分页/归档列表、历史、继续、发送、增量输出、命令/文件审批、用户问题、显式中断和未知请求收据确认。历史浏览不会接管会话；继续仅允许授权 cwd、拒绝接管其他宿主的活跃线程。关闭面板只释放客户端连接，服务端 turn 继续运行。CLI 宿主已统一 adapter 接入，独立 harness 命令行界面尚未提供。

NestOS 使用固定 HTTP API 与节点通信，管理接口不使用 MCP envelope；旧的全局 `/mcp` 与目录 MCP resources 不再提供。

### Agent 会话通道

只有执行中的 Agent 使用 `POST /v1/channel/mcp`，协议为 MCP 2.0 / 2026-07-28。每个通道的凭据只授权其冻结 scope，可调用 session_context、session_report、session_receipt、session_request、session_response，不能调用节点管理 API。Node API 凭据也不能冒充 scope 凭据。Codex 的通道能力由驱动支持与节点实际启用条件共同决定，不依赖项目运行时是否已经创建。

远程 Harness 的 MCP 通道由 [传输插件](src/plugin/mcp/mod.rs) 和 [通道协议与工具](src/http/agent_mcp.rs) 提供；节点管理走固定 HTTP 接口，入口见 [管理操作](src/http/operations.rs)。能力与目录投影由各插件贡献。相关协议和权限回归位于 [MCP 测试](src/plugin/mcp/tests/mcp.rs) 与 [contributions 测试](src/plugin/common/tests/contributions.rs)。

已验证 Codex CLI 0.159.2。项目沙箱在配置的真实绝对路径挂载 harness home，并保留 `/harness` 兼容入口，避免原生 SQLite 索引中的绝对日志路径失效。`harness_session_info` 只读取元信息；普通会话历史优先原生 API，paginated 会话及 `toolDetail: "summary"` 请求读取 home 下 sessions/archived_sessions JSONL。历史使用 8 MiB 的日志窗口，必要时通过有界缓冲向前查找真实 turn_context/task_started，返回最多 100 项/2 MiB，通过 `nextCursor` 加载更早内容。保留真实 turnId、时间和消息内容数组，兼容 custom_tool_call；摘要模式在分页预算前去除工具参数和输出，只返回工具名称、操作、首个非空命令行（最多 240 个字符）和目标文件。事件也支持摘要模式并保留原始游标及审批请求。原生 createdAt/updatedAt 分别统一转换为毫秒，缺失时间返回 null；空名称回退原生请求预览，branchName 独立返回；session.native 不重复附带整份 turns。路径禁止符号链接，未完成尾行等待刷新；不修改原生索引或日志。继续会话使用 `thread/resume` 的 `excludeTurns`，由原生 CLI 确认可用性。

`harness_fork` 调用原生 `thread/fork`，可选名称经 `thread/name/set` 保存，返回 `parentSessionId`。仅授权项目的可写会话允许创建分支；空会话、活动会话和未知结果期间 UI 禁用创建。分支创建同样携带 epoch/requestId，并以回执避免重放。分支是独立的原生会话，历史保留在 harness home。

限制：harness 服务最多 1024 个同时执行的修改操作，回执临时主库最多 256 MiB；每原生运行时 128 个 pending 调用/交互、事件环最多 1024 项/8 MiB、待审批总量最多 8 MiB、每轮提示最多 128 KiB、原生单行最多 8 MiB；客户端 MCP 响应最多 32 MiB。输出 gap 显示需要刷新历史。发送结果未知不重放；epoch 改变表示服务已重启，旧收据不再可确认。app-server 退出后本 profile 拒绝继续写入；需服务重启重新发现，避免悄悄失去接管关系。服务关闭回收监管进程组；主动脱离该组的后代不属于此回收保证。

项目模式允许同一项目或不同项目的多个原生会话同时执行，每个项目 profile 最多 128 个活动 turn。同一会话仍只允许一个活动 turn，提交队列按会话串行；一个会话等待启动审批不阻塞其他会话。原生子树归档和删除与所有在途提交互斥，审批回复和中断继续旁路，以免等待中的启动无法完成。

活动 turn 各自持有文件写入保护租约，共享原生执行活动组；stat、目录、内容、SeqFile 查询、项目搜索和 MCP 目录读取可并发进行。最后一个 turn 结束或对应进程确认回收后才开放文件修改、project_exec 和项目挂载变更。读取为当前观察，不保证原生执行期间的内容快照；revision 同时核对大小、mtime 和 ctime，原地修改也会撤销旧校验值。完成事件必须匹配 session 与 turn；在启动回执之前到达的完成事件有界保留，绑定实际 turnId 后才释放，迟到事件不能结束下一轮。某个 Claude 进程退出只回收自身会话，Codex app-server 回收该实例的全部会话；未确认进程回收时继续封闭文件门闩。并发会话共享项目工作区，独立代码修改应显式使用 worktree；服务不自动创建或选择 worktree。

项目注册不获取原生执行大锁。登记已有目录及创建新目录复用目标目录 admission、短 ID 预留、持久目录原子提交和文件修订校验和 `.nestos` 元数据作用域锁；这些锁只覆盖本次登记和元数据事务，不跨原生轮次持有。重复登记仍核对目录身份并复用原项目 ID。已经在使用的项目挂载、权限或执行环境变更继续经过执行排他准入，不能将注册与改写既有执行拓扑混为同一操作。文件门闩已中毒时注册仍拒绝，不能借独立元数据事务绕过未知进程所有权。

锁按一致性要求划分，不按文件扩展名或是否 `.nestos` 一刀切：普通读取是可变内容的观察；条件写保护目标内容修订；项目目录事务保护身份与注册；元数据作用域锁保护作用域迁移和数据库更新；执行门闩保护未隔离进程与文件修改之间的既有约束。原生进程可绕开服务直接访问文件，不能仅凭不同 projectId 就证明物理目录没有重叠或进程无法访问其他目录。

`project.registration.admitted/completed/aborted` 记录 catalog 准入等待、目录校验/创建、目录身份固定、metadata-scope 与 catalog-persist 阶段，沿既有 traceId/requestId 关联；不记录实际路径、注册参数或文件正文。短临界区只包围实际事务，不对登记操作添加自动重放或重试队列。


Codex app-server 的 stdin 写入和 stdout 读取独立推进；大 prompt 的管道背压不会停止接收其他会话的增量事件和 RPC 回执。请求仍使用有界队列与最多 128 个在途原生调用。会话写入按 session 串行；删除/归档的拓扑锁发生冲突时返回 EBUSY，不排队占住共享拓扑锁，避免一项待授权操作和随后排队的删除拖住其他会话。Claude 初始化仅持有当前会话槽位的锁，最多 16 个槽位同时覆盖已启动和初始化中的会话；未完成握手的会话不阻塞其他会话的控制或实时列表。项目关闭先 fence 对应驱动，再释放共享表锁等待回收；用量文件读取只锁当前会话的游标。

Claude 槽位已满时，先回收最久未活动且没有活动轮次、待处理原生交互或调用借用者的会话进程。进程退出确认后才允许复用容量；关闭等待超时返回 `CLAUDE_SESSION_CLEANUP_PENDING` 并继续占用槽位，全部会话仍活动时返回 `CLAUDE_SESSION_LIMIT`。回收保留原生历史与操作回执；冷会话需显式 `harness_resume` 后再提交新轮次，不将普通读取变为执行。

原生输出通过 `POST /v1/events` 的 fetch SSE 推送。一个应用运行时按节点与身份共享连接，Harness、目录和进程通过 `{id, plugin, args}` 复用；修改命令和回执仍走 HTTP/MCP。Harness 沿用有界 epoch/cursor/gap 回放，文本事件满页立即追赶，断线按已消费游标恢复，缺口重新读权威快照。宿主会话与侧栏由事件触发更新，并保留 15 秒权威状态核对；进程终态通过通知等待。0.4 删除原事件及目录轮询工具，不提供旧节点回退，节点和客户端需配套升级。首字等待和工具停顿仍需结合 turn 生命周期诊断。

验证（在 itookit 根目录）：

```bash
cargo test --offline --manifest-path tools/cells/Cargo.toml
CELLS_CODEX_TEST=1 cargo test --offline --manifest-path tools/cells/Cargo.toml --test harness
CELLS_HARNESS_TEST=1 pnpm --filter @nestos/cells-driver test tests/network.test.ts
```

第一项包含原生协议模拟测试；第二项用独立临时 CODEX_HOME 启动真实 Codex，只验证创建/历史，不调用模型，也不读取个人会话；第三项用真实 MCP SDK、Rust HTTP 服务和模拟 Codex 验证完整操作。

`GET /v1/capabilities` 返回节点的固定 API 描述及安装身份；建议显式设置稳定、唯一的 server_id。原生 harness 由服务端插件注册表适配，共用 Cells 连接，与 Agent scope MCP 凭据分离。


## 目录项目模式

[config.projects.example.toml](config.projects.example.toml) 开启服务端项目 catalog。导出根是项目选择范围，`project_register` 可以绑定其任意层级子目录，或在已有父目录下创建一个新目录。文件、bash 和项目 Codex 使用同一份目录及挂载授权，sync 数据项目独立。稳定 server_id 必须配置，catalog 和 native home 不可放入导出根。

MCP 提供 project_roots/list/read/register/configure/exec；harness 工具增加 projectId/revision/readOnly 上下文。新 harness profile 设置 projects=true，在外层 bubblewrap 内运行；命令应指向可独立运行的 native binary。projects.network 默认为 false；联网需显式开启。目标挂载目录先创建，再提交策略。无法启用沙箱时拒绝执行。

HTTP `POST /v1/api/projects/read` 接受可选的 `includeHarness: true`。响应附带当前身份的 `node` 能力描述；项目获准读取会话且启用了 Harness 时，还附带当前身份的 `harness` 目录。客户端遇到未返回这些字段的旧节点时可分别读取能力和目录。

当前 FileGate 的写入保护仍是安装级，turn 执行期间文件修改可能返回 EBUSY，只读文件访问不参与原生 turn 互斥。VMM 和项目级并发尚未实现，已留共同 ProjectLauncher 端口。详细授权、兼容行为与验证范围见 [项目模型](../../doc/design/cells-project-model.md)。

同时启用 `[projects]` 与 `[sync]` 后，目录绑定支持数据集落地、目录回传和双向同步。
使用 `project_sync_directories` 浏览项目内的已有子目录；绑定和预览不写入文件。
`project_sync_configure` 根据 policyRevision 改方向并使旧预览失效。
`project_sync_preview` 返回新增／覆盖操作、方向和包含两侧摘要的 conflictDetails。
`project_sync_compare` 对当前计划提供最多 256 KiB 的 UTF-8 文本及基线；二进制和大文件只返回说明。
`project_sync_resolve` 选择 dataset／directory 来源并生成新的 planId，复核后使用 execute 确认。
回传复用 sync 的 CAS 发布与持久回执，关闭面板或未知结果时通过 status 继续同一计划。
默认更新模式保留目标独有文件，不传播删除、不穿透附加挂载或 .nestos；镜像删除未开放。

命名统一为 `cells`：包名、命令、仓库、日志、`CELLS_*` 环境变量、`cells_capabilities` 发现工具、`itookit/cells` 元数据键、`cells://` 资源 URI 与 `x-cells-*` 授权头均使用新名称。客户端使用 `@nestos/cells-driver` 和 `createCellsDriver()`，不提供旧名称兼容入口。


### 项目与原生会话搜索

`project_resolve_path` 在当前 projectId/revision 和授权下解析绝对运行时或物理位置，返回项目相对文件路径、匹配类型及目录长度；目录边界取最具体匹配，遮蔽和符号链接限制沿用项目文件访问。该接口不授予文件读取能力；实际打开仍须通过项目文件协议。`projectPathResolution=2` 表示回执同时包含当前项目绑定；版本 1 需要单独读取绑定。

`project_search` 接收 projectId/revision/query/mode（name/path/content）及可选项目相对 directory。发现描述的 fileSearch 仅在隔离执行和 `/usr/bin/rg` 可用时声明；执行使用固定 argv、字面/忽略大小写（支持换行）匹配、只读 pinned 项目视图，无网络和 symlink 跟随，保留嵌套 mount 遮蔽并排除 gitignore、隐藏、私有及原生 home。上限为 100 条、2 MiB 单记录/单文件、16 MiB 扫描输出、10 秒、4 并发；流式解析时先筛选目录再截断结果，超额明确 truncated。fileSearchVersion=2 表示名称与目录范围契约。无匹配与进程/隔离错误分别返回；取消回收子进程。

文件 discovery metadata 与原生 profile 的 `searchKeywords: true` 声明多关键字 AND：横向空白分词、顺序不限、忽略大小写，所有词须命中同一名称/路径、文件行或原生消息。显式换行仍为字面多行片段。文件内容只启动一次 rg，以最长字面词筛选候选，收集器验证全部词后再计入 100 条上限；多词时不按单个词的 rg `--max-count` 提前截断。Codex、Claude Code、DSH 的结构化历史共用同一匹配规则，私有上下文和角色筛选继续生效。

原生运行时以项目/profile 为回收单位：连续空闲且没有访问 5 分钟后卸载，后台每 60 秒做一次内存检查。执行、未解决对话框与在途 driver 引用均阻止卸载；待回答不会自动取消。DriverSlot 保留元数据、授权与操作回执，释放进程/连接后按需重建；历史继续由 harness 原生存储提供。网页关闭不触发中断或删除，重新打开可继续显示尚存的交互。共享运行时中有任一活动会话时保留整个 driver，避免终止其他会话。

执行中的 Codex 最新历史读取原生 `thread/read`，不优先使用尚未写完的 rollout 文件；更早历史与空闲历史保留文件分页。原生回复在有序 stdio 读取点捕获 `eventCursor: {after, eventEpoch}` 并随历史返回，客户端从该边界继续消费，避免长回答刷新、重开或事件缺口修复后重复拼接正文。

目录范围通过 rg 的 `--ignore-file /dev/stdin` 在遍历阶段剪枝，规则随标准输入传入，不落盘、不经过 Shell，也不引入 fd。保留 `/workspace` 为遍历根，避免显式目录参数绕过隐藏、忽略或链接策略；项目自有忽略规则仍优先，输出再次校验目录范围。名称中的通配符按字面转义；隐藏目录、含换行的目录或规则超过 2 MiB 时保留原有遍历与结果过滤。rg 自行选择线程数，查询数量仍由四个工作槽限制。

Codex、Claude Code、DSH 声明 capabilities.search 和 searchPrompts，`harness_session_search` 接收 profileId、可选 projectId/revision、query、mode（title/content/prompt）、archived。经授权列表和原生历史解析读取用户/assistant 文本与命令摘要，不递归扫描 home。最多 20 页列表、每会话 64 页历史、16 MiB、100 条、15 秒、2 并发。结果携带原生 session/turn/item 身份；超限 truncated=true，当前无续页。状态保留 statusDetails.activeFlags 和最近 turn 结果；notLoaded/未知枚举不推断已经完成，独立 CLI 的可读历史不代表本服务有控制权。


### 原生管理与内联附件

Codex 的 `capabilities.checkpointFork` 表示支持经验证的 `harness_fork.lastTurnId`。节点先确认来源回合已终结，再使用 [app-server 检查点 fork](https://learn.chatgpt.com/docs/app-server) 并核对新 thread 的最后回合。成功回执包含 `checkpoint:{sourceSessionId,turnId,verified}`；如果原生端忽略边界或验证无法完成，仍保留已返回的 session 和 committed 回执，`verified:false` 与具体 code 阻止客户端选择该分支，不能伪装成没有创建。旧 `fork` 布尔值只表示原来的 latest 分支能力；其他适配器未声明 checkpointFork 时拒绝 lastTurnId，不按 kind 猜测能力。

原生边界验收可运行 `python3 src/plugin/harness/tests/real_checkpoint_fork.py`（可用 CODEX_BINARY 指定二进制）。脚本使用临时 CODEX_HOME、空工作区与本地拒绝端点生成两个终结失败回合，实际验证指定第一个回合 fork 后只保留该前缀；不读取个人会话或使用真实模型服务。已验收 Codex CLI 0.164.0。此能力不代表原 thread 的条件追加，也不隔离工作区或项目记忆。

Codex rollout 历史的用户项保留 `internal_chat_message_metadata_passthrough.content_item_kinds` 为 `contentItemKinds`，仅在类型和数量与 content 数组对齐时透传，并优先采用同一元数据的原生 turn_id。项目指令、环境和真实用户正文因此可由展示层区分；不按文本内容猜测来源、不删除或改写上下文、不改变发送行为。旧日志或没有此元数据的其他 harness 不补造来源。

Codex 提供 `harness_rename`、`harness_archive`、`harness_unarchive`、`harness_delete`，均要求可写授权并使用 epoch/requestId 回执去重。rename 调用 thread/name/set，不 resume，客户端不因既有指令队列而禁止修改标题；archive 允许本实例持有且原生状态明确 idle，或原生 notLoaded 历史；后者不表示外部进程已空闲，归档不会停止独立 CLI。归档前核验派生子会话的授权与状态，归档后释放所有权；unarchive 核验恢复的原生 cwd，不 resume、不启动 turn。delete 调用原生 thread/delete，要求受控 idle 或已归档 notLoaded，前置有界核验全部派生子会话的授权和状态；回执返回 deletedSessionIds，原生负责日志及元数据删除，项目文件保留。

`harness_turn.attachments` 接受最多 5 个内联 text/image：UTF-8 文本每个 64 KiB，PNG/JPEG/WebP 图片解码每个 256 KiB，编码内容总计 512 KiB。拒绝非法名称、二进制文本、宿主路径、远程 URL、其他图片格式和超限内容，在启动 turn 前完成验证。MCP JSON body 上限为 2 MiB，以容纳合法附件的 JSON 转义；其他 JSON 路由仍为 512 KiB。


Codex 项目会话列表批量使用 Cells 私有的 SQLite 标题索引。节点启动、原生回合和标题事件会从 `session_index.jsonl` 增量同步名称，列表读取时也检查外部 Codex 写入。列表只补齐当前页的会话名称。原生改名确认后更新索引，索引失败时记录 `harness.catalog.titles`，保留原生回执并由后续同步补齐。

### Google Antigravity

使用 [profiles/agy.example.toml](profiles/agy.example.toml) 添加 `kind = "agy"`，并绑定获准使用该账号的主体。`home` 存放 Cells 的私有状态和会话 ID 绑定。要共享终端会话，设置 `agy_home` 为该用户的 HOME，例如 `/home/li`。Cells 和终端使用 `agy_home/.gemini/antigravity-cli`，共享模式新建会话时保留项目的物理工作目录。Bubblewrap 项目只挂载 agy 数据目录和已配置的密钥环 socket。省略 `agy_home` 时，两类数据继续由 `home` 下的各自目录承载。

个人 Google AI 订阅通过 Google OAuth 登录。使用 Firecracker guest 镜像时，通过 `vmm.sh agy-login <VM_ID>` 在同一 profile 中完成登录，专用密钥环和账户状态随根盘升级迁移。Gemini API Key 模式可按 Google 文档在 profile 的 `.gemini/antigravity-cli/settings.json` 设置 `"modelProvider": "gemini"`，并向 Cells 服务提供 `GEMINI_API_KEY`。[Google Antigravity CLI 认证](https://antigravity.google/docs/install/)

Cells 从 `agy models` 获取当前账号的模型及可用推理等级。会话列表只读 agy 1.5 的 `conversation_summaries.db`，按授权的项目目录筛选。每次查询最多检查 10,000 条候选摘要，SQLite 的筛选和排序可能读取更多索引条目。列表分页显示匹配的摘要。

普通 AGY 会话默认通过 [ACP](https://antigravity.google/docs/cli/acp/) 发送、流式接收和续接原生会话。Cells 继续使用项目目录、挂载和网络策略。网页读取 ACP 报告的上下文上限和占用，账户额度取决于原生接口是否提供。一次性工具审批在网页确认，取消会清除待办审批。网页显示 Cells 当前进程内记录的最近 12 轮，附件暂未接入。兼容旧版 CLI 时可在 AGY profile 设置 `agy_stream_json = true`。

项目会话打开 Cells 会话通道后，该轮沿用 [headless NDJSON](https://antigravity.google/docs/cli/headless/) 和现有 MCP 权限配置。驱动开放 5 个获准的通道工具，用来读取上下文、提交请求和报告以及读取回执。凭据只写入 Cells 私有临时目录。新一轮按会话和当前工作目录重新核对通道，进程结束后移除临时配置。

AGY 回合由 Cells 按活动管理。输出、工具调用和步骤更新会延长 5 分钟空闲时限，回合可以持续运行超过 5 分钟。等待手工审批时启用独立的 5 分钟审批时限，收到审批后重新计量执行空闲时间。连续无活动和审批过期分别记录 `AGY_TURN_IDLE_TIMEOUT` 和 `AGY_APPROVAL_TIMEOUT`，取消仍立即进入清理。

AGY 的 ACP 工具审批使用项目执行设置中的 Cells 授权策略。「允许读」适用于能核验为项目内文件读取的请求，「都允许」适用于驱动能识别的原生工具。未识别工具提示逐次确认。会话可以授权重复读取或允许所有可识别的原生工具，授权绑定到当前策略版本。使用 `/permissions` 查看策略，使用 `/permissions:reset` 撤销会话授权。旧版 CLI 模式和带 Cells 会话通道的轮次仍使用既有 MCP 权限，启用其它项目策略时要求 ACP 并拒绝旧传输。

### Claude Code

配置已安装的 Claude CLI；省略 `home` 时读取运行 Cells 的有效系统用户的 `~/.claude`，显式本机私有目录对应 `CLAUDE_CONFIG_DIR`。多身份配置的追加式模板见 [profiles/claude.example.toml](profiles/claude.example.toml)，须绑定已有 principal。项目实例复用 ProjectLauncher 和 Bubblewrap 的目录、mounts、网络授权：

```toml
[[harnesses]]
id = "claude"
kind = "claude"
command = "/usr/local/bin/claude"
home = "/srv/cells/claude-home"
projects = true
```

真实验收版本为 Claude Code 2.1.209。控制使用 [Agent SDK 流式输入](https://code.claude.com/docs/en/agent-sdk/streaming-vs-single-mode) 的 stream-json、initialize/control_request/control_response；每个受控会话独立子进程，最多 16 个。新建、恢复、文本/图片附件、中断、工具审批及 AskUserQuestion 转换为统一 harness 接口。使用 manual 权限模式和 stdio 审批通道；不跳过审批。turn 收到相同原生 user UUID 的 replay，或受控当前 turn 的原生 result 后确认回执；超时或断线结果未知，不自动重发。0.4.3 将 HTTP 的 25 秒观察预算与后台原生确认的生命周期分开：turn 的回执接收器持续归原共享 mutation worker 所有，迟到的确认仍能持久写入同一 requestId；独立 operation 查询可读取该事实。控制和管道写入仍有有界等待，取消不等待原提交回执，进程退出会释放等待并保留 unknown；不以管道写入、active 或助手块冒充原生接纳。诊断记录原操作、Session/turn、阶段、错误类别与耗时，不记录正文或凭据。客户端关闭只释放观察，不中断远端 turn；服务端关闭回收进程组和审批请求。

在 NestOS 的远程项目设置中，可为 Codex、DSH、Claude 选择默认审批。缺省为询问。允许或拒绝在 Cells 收到原生工具审批时生效，站点连接和用户问答沿用各自的交互。Claude 可选择仅允许明确指定绝对路径的 `Read`、`Glob`、`Grep`。保存默认值使用独立版本，正在运行的会话可在下一个请求应用新规则。

审批卡片的「本会话允许所有原生工具操作」作用于当前受控会话，项目规则变更或会话断开后失效。Claude 也可仅记住参数完全相同的读取请求。`/permissions` 可在执行期间查看默认规则、会话授权和待审批数量，`/permissions:reset` 可在空闲时撤销由 Cells 记住的会话授权。

历史只读解析私有 home 的 `projects/*/*.jsonl`，按实际 cwd 核验项目归属，拒绝链接和越界，不修改原生索引。目录列表检查最多 2048 个目录名称、8192 个文件、16 MiB 元信息及 5 秒；历史每次读取 8 MiB 窗口，返回最多 100 项/2 MiB。真实用户 UUID 定义轮次，多条 assistant 消息保留该身份；工具只返回摘要。恢复使用[原生日志绝对路径](https://code.claude.com/docs/en/sessions)，兼容宿主 cwd 与项目沙箱虚拟 cwd 的差异；恢复前核验整份日志的身份及 cwd，日志上限 16 MiB，超限明确失败；历史读取与恢复验证共用 4 个 blocking 工作槽。搜索共用 100 条/16 MiB/15 秒预算及每会话 64 页上限。

独立 CLI 历史可发现，状态为 notLoaded、owned=false；读取不获得控制权，显式 resume 才建立本服务的独立受控进程，不能接管外部正在运行的进程。Claude 当前未声明 fork/rename/archive/unarchive。新建空会话由原生子进程持有，首条消息写入前不保证重启后可发现；原生 JSONL 落盘可能稍晚于 result 事件，历史刷新会获取随后写入的记录。

```bash
cargo test --test claude --test project_watch
cargo build
python3 src/plugin/harness/tests/real_claude.py
```

最后一项为安装真实 CLI 后可选的验收：使用临时 home/项目、本地 Anthropic 协议 peer，验证原生审批写文件、图片、独立 CLI 发现及恢复；不访问个人数据或云模型，不代替桌面视觉验收。

### 项目目录变化

发现元数据的 `directoryEvents: true` 声明项目目录订阅，`events` 描述统一 SSE 入口。projects 订阅携带 projectId/revision，只推送 version/gap/truncated，不包含宿主路径、文件名或正文。Linux inotify 使用 pinned 根与 mounts，不跟随链接，不扫描隐藏目录、原生 home 或被挂载遮蔽的目录；异步等待内核就绪，新增目录与队列溢出重建监听并重新注册等待句柄，溢出报告 gap。

最多同时 16 个目录订阅，关闭流即释放监听，不维护 watchId 租约或 unwatch 操作。建立监听最多覆盖 2048 个目录、50000 项及 2 秒，覆盖不足明确返回 truncated，不能据此声称完整观察。授权与项目 revision 在发送前重新核验，没有原生会话也能观察目录。目录变化不表示外部会话正在运行，也不授予控制权。

项目服务初始化按现有订阅容量准备进程文件描述符软上限：16 × 2048 × 两代监听重建 + 4096 个普通读写/传输余量，目前为 69632。只在管理员硬上限内提升继承的软上限，不降低既有更高值，不修改硬上限或目录覆盖预算。`project.watch.capacity` 记录调整前后数值、硬上限、所需容量及结果；硬上限不足或系统调用失败明确报告 `PROJECT_WATCH_FD_LIMIT_INSUFFICIENT`，不声明已满足容量。低软上限回归在独立子进程覆盖两个 1200 目录订阅、重建、文件读取和释放，另验证低硬上限保持不变。

Codex/Claude 子进程只继承允许列表内的环境；代理保留 `HTTP_PROXY/HTTPS_PROXY/ALL_PROXY/NO_PROXY` 及各自小写形式，证书保留 `SSL_CERT_FILE/SSL_CERT_DIR`。大小写同时存在时原样传入，由原生客户端决定优先级。不把代理凭据写入日志，不自动覆盖全局代理设置。

## Native usage snapshots

Codex and Claude profiles advertise `capabilities.usage`. The read-only `harness_session_usage` tool returns `{sessionId, scope: "transcript", source: "native-history", revision, complete, observedAt, totals, entries}`. Session history and inspection also include this snapshot as `session.usage`, so viewers need no additional usage poll. Each entry contains its native turn/model/provider identity and disjoint input, cache-read, cache-write and output token buckets. Reasoning tokens are informational and already included in output.

The reader caches file identity and byte offset, processes at most 32 MiB per request, and reconstructs after restart. Partial/oversized records and counter resets mark incomplete results; entry capacity is bounded at 8192. Repeated Codex cumulative snapshots and Claude message frames do not accumulate twice. Failed/cancelled turns retain their recorded usage. Read errors set `usageUnavailable` on the session without blocking history. No prices, currency conversion, billing rules or ledger writes live here.

The transcript scope includes inherited branch history and only the usage records present in the selected native transcript. It is not newly incurred branch spend or a provider bill, and must not be summed across branches as account billing. Consumers choose their own pricing policy and explicitly label estimates.

## 目录共享与多身份授权（0.2）

参考 [config.access.example.toml](config.access.example.toml)。`principals` 为每个用户声明稳定 `id` 和 Bearer 或 Basic 凭据；一个身份当前配置一个凭据，轮换凭据不改变身份。不要混用顶层旧凭据和 `principals`。多身份模式要求稳定 `server_id`。旧单用户配置继续有效，对应稳定身份 `owner`；旧 catalog 中的 owner=0 自动解释为 owner，其他数字身份拒绝迁移。切换到多身份时需要保留 `id="owner"` 才能继续访问原 owner 项目，不自动转交给配置中的第一个用户。

每个 export 是一个目录共享单元，`access` 为服务器上限。`public=true` 允许匿名和已认证用户读取；`[[exports.grants]]` 按 principal 分配 ro/rw，`execute=true` 独立允许执行，缺省为 false。公开权限始终只读，显式非法凭据返回 401，不降级匿名。目录根继续禁止重叠；第一版统一继承共享根权限，不提供组、嵌套覆盖或公开目录内私密子目录例外。文件、SeqFile、项目挂载和进程均校验同一服务端授权，去掉项目 headers 不能扩大用户的 export 权限。

匿名身份只提供文件读取，不能登记项目、执行命令、访问 sync 或原生历史。认证用户的项目绑定和会话是私有的，共享文件目录不共享聊天历史。原生 profile 必须显式绑定 `principal_id`、使用 `projects=true`，不能使用无项目上下文的旧 workspace 控制入口。不同身份的 harness home 必须互不重叠，且均在 exports 之外。只读目录可以显式授予 execute，以 ro 沙箱挂载运行自己的分析会话；rw 本身不授予执行权。模型账号、home 和审批不能扩大外层目录挂载。

能力发现返回当前 principal 与 grant revision。客户端可在所有文件/MCP 请求附带 `x-cells-principal` 和 `x-cells-grant-revision`；服务端发现身份或授权版本不匹配时，在操作前返回 AUTHORIZATION_CHANGED。项目描述返回有效权限，写权限降为只读后仍可读取原项目；旧服务端上限和客户端选择始终取交集。授权快照包含可见目录的物理身份及 profile home 范围，不能仅依赖显示名称作为缓存身份。

ACL 可通过下述本地管理 CLI 修改配置，重启后生效，不提供在线 ACL 管理接口。重启按原有流程停止和回收进程；客户端需重新发现能力并刷新受影响绑定，不将授权版本变化视为可重放写入。同步仍使用一个配置的 principal/namespace，仅对应身份可访问；多身份模式不会把单个 sync namespace 自动开放给所有目录用户。

itookit 的 MCP 编辑器支持 Bearer、Basic 和显式匿名访问；各连接绑定自己的身份与权限快照。此模式支持不同 itookit 实例共享 cells；同一个 NestOS httpd 当前仍是单用户运行时，客户端证书只是准入，不是多租户隔离。


## 目录授权管理 CLI（0.3.2）

目录本身不保存单独的密码。Bearer/Basic 验证用户身份，export 的 grants 决定该身份可以读、写或执行哪些目录。同一身份可访问多个目录，同一目录可向不同身份开放不同权限；`public` 独立开放匿名只读。配置中的 `access` 是共享目录的上限，`execute` 独立于读写权限。

```bash
cells --help
cells access --help
cells access --config /srv/cells/config.toml list
cells access --config /srv/cells/config.toml validate

# Existing single-user credentials become principal owner, retaining existing permissions.
# Preview first; no configuration, lock or backup file is written by --dry-run.
cells access --config /srv/cells/config.toml --dry-run init
cells access --config /srv/cells/config.toml init

# Provision a credential using the operator's existing environment or service EnvironmentFile.
# Example token generation; keep the same value available to the restarted service.
export CELLS_ALICE_TOKEN="$(openssl rand -hex 32)"
cells access --config /srv/cells/config.toml principal add alice --token-env CELLS_ALICE_TOKEN
cells access --config /srv/cells/config.toml grant alice project ro
cells access --config /srv/cells/config.toml grant alice project rw --execute

# A new share has no implicit authenticated grants. Paths must exist and cannot overlap exports.
cells access --config /srv/cells/config.toml share add reference /srv/reference ro
cells access --config /srv/cells/config.toml grant alice reference ro
cells access --config /srv/cells/config.toml share set reference --public true
cells access --config /srv/cells/config.toml check anonymous reference read
cells access --config /srv/cells/config.toml check alice reference write

# Remove explicit access; inherited public reads still apply until public is disabled.
cells access --config /srv/cells/config.toml revoke alice reference
cells access --config /srv/cells/config.toml share set reference --public false
cells access --config /srv/cells/config.toml share remove reference

# Rotate credentials without changing principal identity or its project/session ownership.
cells access --config /srv/cells/config.toml principal credential alice --token-env CELLS_ALICE_NEW_TOKEN
cells access --config /srv/cells/config.toml principal add bob --username bob --password-env CELLS_BOB_PASSWORD
cells access --config /srv/cells/config.toml principal remove bob
```

`--config` 可放在命令参数前后；省略时沿用服务的 `config.toml` 查找规则。所有输出为 JSON，只有身份、凭据来源字段名和权限，不打印凭据值。拒绝的 `check` 会返回 `allowed: false` 并以非零状态退出；结果明确标记 `scope: configured-policy`、`runtimeVerified: false`，用于配置决策，不代表运行中进程已经应用修改。检查通过只证明认证、目录、原生 profile 等相关配置可被解析，不证明独占写锁、沙箱、模型登录或网络可运行。

环境变量引用会使用当前 CLI 进程的环境进行校验；运行服务也必须能读取这些环境变量。命令不接受明文 token/password 参数，以免凭据落入 shell 历史或进程参数。目录权限按已登记的共享根继承，不能用该 CLI 给同一 export 的子目录覆盖权限；不同访问策略应使用互不重叠的 export。

CLI 分为三层：`cli/` 解析参数和显示结果；`admin/` 编排本地管理、迁移与原子配置事务；`config/inspect` 复用 `config/authorization` 编译器。检查只读打开目录，不创建项目或同步库、不初始化导出写入恢复状态，也不启动 harness。

每次有效修改先完成完整的目录授权校验，再在配置同目录原子替换，并保留 `config.toml.backup-*.toml` 原始备份；新配置与备份权限均为 0600。合作式编辑锁和提交前的原文件核对拒绝并发覆盖；失败不替换原配置。`--dry-run` 只返回预览，不写文件。顶层注释与其他设置保留。导出授权统一写为每个 `[[exports]]` 内的 `grants = [{ principal = "owner", access = "rw", execute = true }]` 数组，避免新增导出后误把后续 `[[exports.grants]]` 归给新目录；旧式嵌套表仍可读取，管理命令保存时会规范化授权数组。共享移除只移除配置，不删除目录文件；被 grants、harness 或启用中的 sync 引用的身份，以及最后一个身份，不可直接删除。

`access init` 保留稳定身份 `owner`、现有凭据、目录上限和执行权限，补齐项目模式原生 profile 的 `principal_id=owner`。原配置缺少稳定节点 ID 时生成并保存一个；已有 ID 不变。存在旧式、非项目模式 harness workspace 时拒绝迁移，需先显式整理其配置。修改完成返回 `restartRequired: true`；重启后客户端重新发现身份和 grant revision。CLI 不自动重启服务，也不修改项目、会话数据。

`prompt` 只匹配 userMessage；原生 `contentItemKinds` 对齐时排除已知注入上下文，未知来源文本保持可见。DSH 与 Codex 共享有界授权列表/历史分页搜索，Claude Code 保留自身的原生 JSONL 授权解析。新增范围由能力声明协商，不在应用宿主退回读取全部原生历史。

## Native harness slash commands

`harness_profiles` advertises `capabilities.slashCommands`. `harness_commands` takes the selected `profileId` and optional `sessionId`, returning a bounded `commands` list with `name`, `description`, `argumentHint`, `kind` (`prompt` or `action`), optional definition `id`, `revision`, and `execution` (`query` or `serial`). Catalog reads do not create a conversation or adopt native execution. Session-dependent catalogs appear after native initialization. Old descriptors without `execution` remain serial.

`harness_command` takes `profileId`, `sessionId`, `command`, optional string `arguments`, plus the existing `epoch` and `requestId`. Project calls retain `projectId` and `revision`. It uses the same authorization, mutation serialization and receipt lookup as other harness writes; unknown results must be reconciled, never replayed with a new request ID. Commands may return no turn, a `turnId`, or a native `commandId` with `output` and `failed`. A committed command with a failed handler remains a committed operation.

Pass `expectedCommand: {id?, revision?}` to bind dispatch to the discovered definition. The node validates the current descriptor before admitting a query and again before execution; changed bindings fail with `HARNESS_COMMAND_CHANGED`. Legacy explicit queries accept no arguments or model override and retain mutation receipts. When `capabilities.commandQueries` is true, use the independent read-only port below instead. `/session:status` reports observed runtime state, exact turn identity when known, `scope` (`controlled` or `external`) and `loaded`; it never adopts an external session. `/status` is an alias only when the native catalog has no command with that name. External history cannot prove execution owned by another process is idle.

Command results may carry `status: running|completed`. Asynchronous compact work emits `harness/command/updated` with command and exact turn identities; accepting the RPC does not finish the work. Serial instruction queues retain their own admission receipt even when later queries run, and wait for completion evidence before advancing. Lost events may be repaired from the exact native turn; an unknown receipt is never replayed.

- Claude: discover the initialized SDK command list, including project/plugin commands and aliases. Cold sessions use a short-lived, nonpersistent SDK process in their verified working directory without adopting the session. Compact and its aliases are actions and may complete without a user-message echo; other prompt commands dispatch the exact slash input. Interactive-terminal-only commands are not synthesized.
- Codex: use `codex app-server` with its default stdio transport. Expose `/compact` through asynchronous `thread/compact/start` and `/review [instructions]` through inline `review/start`. `/models`, `/mcp`, `/skills` query native APIs; discovered `/skill:<name>` commands use typed skill inputs. Duplicate skill names receive path-derived identities and disambiguated command names. Other terminal UI commands are not forwarded as ordinary prompts.
- Claude: preserve compact boundaries, local command output and `session_state_changed` events enabled by `CLAUDE_CODE_EMIT_SESSION_STATE_EVENTS=1`. `/session:models`, `/session:mcp`, `/session:context` query supported SDK controls; unavailable controls return a capability error instead of becoming prompts.
- DSH: use `commands/list` only while an authorized observation is attached and pinned, then call `commands/execute` for native serial commands. Native discovery can resume an Agent. Cold and archived sessions expose adapter-owned queries with `observation: {complete: false, code}`. An attached session can reset its Cells approval grants with `/permissions:reset`, including during native catalog conflicts. Those conflicts also retain the adapter-owned queries. Native command/run and command/done records retain their command identity in history. `/session:models` queries the model catalog. Native descriptors lacking explicit query semantics remain serial; command names alone never grant concurrent execution.

Codex exposes `/goal:status` as a read-only query. `/goal` displays the current goal. `/goal <objective>`, `/goal edit <objective>`, `/goal pause`, `/goal resume`, and `/goal clear` use the App Server goal RPCs on a controlled session. Project-scoped Codex sessions currently allow inspection, pause, and clear. Starting, editing, or resuming a goal there returns `HARNESS_PROJECT_GOAL_CONTINUATION_UNAVAILABLE` because native continuation can start a new turn after Cells releases the project activity lease.

Claude, DSH, and AGY ACP expose `/goal` when their native session catalog advertises it. Arguments and completion follow the native SDK, DSH command API, or ACP session respectively. AGY keeps the discovered catalog scoped to the session and learns it during ACP exchanges. The AGY stream-JSON transport has no slash command catalog.

Adding another harness uses its driver-owned catalog and dispatch; the gateway and UI do not maintain a global list of command names.


### Independent command queries

Profiles with `capabilities.commandQueries: true` expose `harness_query`. Supply `profileId`, `sessionId`, an advertised query `command`, correlation `requestId`, optional `expectedCommand: {id?, revision?}`, and the usual project identity/revision. No execution epoch is required. This is a read operation: it does not allocate a mutation receipt, acquire a mutation queue, resume a session, or submit a prompt. Serial commands, meaningful arguments and model overrides are rejected by the adapter. The response is a completed command observation with `commandId` equal to the correlation ID and no `turnId`.

Built-in state queries do not depend on full native command discovery. Clients must negotiate the capability before sending this request; older nodes retain their conservative command/receipt path. A host may save the resulting report in its existing recovery/history store and acknowledge that report independently of input submission. Query-report recovery must not call `harness_operation`; an absent durable report is not evidence about any native execution. Unknown reports never authorize replaying an execution command.

### Native models and reasoning

Profiles advertise `capabilities.models`. Read `harness_models` with `profileId` and optional authorized `sessionId` to obtain `models: [{id, label, reasoningEfforts: [{id, label}], defaultReasoningEffort?}]`, optional `default`, and known `current` selections. Selection IDs are opaque to clients. Missing current metadata does not imply a default was applied. Codex discovery follows bounded native model-list pagination; DSH includes routable providers only; Claude uses SDK model metadata and does not invent effort levels.

Pass `selection: {modelId, reasoningEffort?}` with `harness_turn`. The adapter checks that the model and effort belong together before submitting the prompt. Codex passes model/effort to turn/start; Claude applies set_model and session-only apply_flag_settings before the user frame; DSH applies session/selectModel before session/prompt. The entire operation retains normal requestId/epoch receipts and session serialization. Settings changes do not write user or project configuration files. An unknown result must be reconciled, never automatically replayed.

Claude model discovery without a live session initializes a short-lived SDK process using --no-session-persistence, reads metadata, and drains the process without sending a prompt. Prompt-kind slash commands may carry a selection; native action commands retain their own configuration semantics and reject an explicit selection override.

Codex 的 `capabilities.steer=true` 协商 `harness_steer`：必填 sessionId、turnId、prompt、epoch、requestId，可带已有内联附件。节点核验项目控制授权和会话所有权，调用 `turn/steer` 并传 expectedTurnId；原生拒绝过期轮次，不新建 turn。追加操作允许穿过正在等待审批的提交锁，共用修改回执去重；未知结果只查询原回执，不自动重发。Claude 也声明 steer，通过流式用户消息 priority=next 在原生安全时机读取，不强制中断工具。原轮若先结束，原生回显会建立实际新轮，结果以 targetTurnId 保留请求目标、turnId 返回实际轮次；不能把新轮伪装成原轮。未声明 steer 的驱动仍按 turn 排队。

`capabilities.metrics` 协商只读 `harness_session_metrics(profileId, sessionId)`，项目授权沿 session read。Codex 从原生事件/历史提取上下文最近占用与容量，从 account/rateLimits/read 提取额度窗口和重置时间；Claude 查询 get_context_usage，并保留 rate_limit_event 和最近 result.total_cost_usd 的原生估算。返回统一 metrics，过滤账号 ID、邮箱、凭据和原始响应；查询不创建、不 resume、不发送 turn。原生费用和宿主当前价格估算均不是账单，未知数据不填零。原生控制查询有3秒边界，失败按 context/quota 分类返回局部错误。

AGY ACP 节点通过 `capabilities.freshMetrics` 支持 `harness_session_metrics` 的可选 `fresh: true`。已有缓存时立即返回上次的额度和观测时间，并请求后台运行 `agy -p /usage`；下一次读取可取得新缓存。同一登录目录合并并发查询，手动刷新间隔至少 15 秒，常规后台刷新间隔为 5 分钟。失败保留上次成功值，后续读取展示具体额度错误。

### Read-only session digest

`harness_session_digest` is negotiated by `capabilities.sessionDigest`. It projects explicit user text and visible assistant text without model calls, tool bodies, reasoning, or auto-loaded context. Missing user provenance is reported as `omittedUnclassified`, never guessed from text. It accepts `cursor`, `expectedRevision` and `metadataOnly`; all reads retain project authorization and revision checks. Metadata is allowlisted and omits native payloads, usage history and log paths. Older unclassified records may require manual review. The endpoint does not resume sessions or prove that an external process is idle.

### 已接纳执行的故障恢复基准

Codex profile 可设置 `[harnesses.codex] reasoning_summary = "auto"`（也接受 concise/detailed/none）。未设置时继承原生偏好；设置后普通输入和 prompt 命令在 `turn/start.summary` 显式覆盖，已有线程下一轮也生效，不改 model、effort 或 service tier，不因原生拒绝而重发。升级 profile.command 的 Codex 二进制只影响下次创建原生运行时；不要为版本对齐中断正在执行的共享运行时。

位于已挂载 harness home 内的可执行文件保留原路径，以便解析同目录辅助程序和资源；这不额外挂载其父目录。其他非系统路径仍只映射单个可执行文件到 `/opt/harness`。

Codex 声明 `capabilities.executionRecovery`。会话历史及 `harness_session_info` 的 session.executionRecovery 返回 running/detached/unknown、checkedAt、runtimeId、processId、childPid、runtimeStartedAt；runtimeStartedAt 是本运行时启动时间，不冒充 /proc 的精确进程启动时间。原生状态 active 或写锁 held 时为 running；仅在 notLoaded、owned=false、loaded=false、没有 activeTurnId 且写锁确认为 not-held 时为 detached，其余为 unknown。它只证明当前控制关系与占用，不是某个 turn 的执行终态。

httpd 可在用户显式确认后，依据新读取的 detached 证据结束旧队首等待，把结果未知及证据保存到原用户恢复 journal，并暂停后续队列。超时只触发检查，不自动 kill、不伪造终态、不重放。正常中断使用精确 sessionId/turnId；Codex app-server 当前可能承载多个会话，强杀其进程组会影响同一运行时的所有会话。保证单会话强杀隔离需要独立的每会话进程生命周期，当前接口不承诺这种隔离。

Codex rollout 回退历史将带明确 `turn_id` 的 `task_complete` / `turn_aborted` 分别投影为 `completed` / `interrupted` 的空消息轮次，与消息页一同返回，供客户端按精确 turn ID 结算。终态记录也计入每页 100 项及 2 MiB 限制；分页不补造缺失终态。正文、普通 error、task_started、会话空闲及无 turn_id 的记录均不证明完成。lastTurnResult 的历史回退只读取与 lastTurnId 匹配的轮次，不能借用页末另一轮的结果。`harness.history.terminals` 日志只记录会话、阶段、终态数量和耗时。

`harness_session_info` 与历史返回的 `session.historyRevision` 由经目录授权打开的 rollout 文件身份、大小及纳秒修改/变更时间生成，不读取正文计算版本。历史先取版本再读内容，避免把并发追加但尚未读到的内容错误确认为已同步。外部 CLI/桌面进程不会向本节点 App Server 的 stdio 广播事件，消费者须用该版本核对外部历史；文件版本不证明 turn 完成或执行权归属。

### Project execution profiles

`[projects].execution_profiles` contains administrator-owned profiles with unique `id`, `name`, optional Unix `user`, explicit authentication `principals`, inherited node-service environment names (`inherit`), fixed `variables`, and read-only `mounts` (`source`/`target` absolute paths). Projects choose an authorized profile through `project_execution` / `project_set_execution` with revision CAS and ordinary environment overrides. Cross-UID execution requires a root node service; supplementary groups are cleared before dropping GID/UID. The selected user's login shell is never loaded. HOME alone does not expose host files; configure required mounts explicitly. Keep secrets in inherited service variables, outside project overrides. Existing nodes without the advertised `projectExecutionEnvironment` capability reject the new settings client before mutation.

Executable directory projects use immutable readable IDs (1–64 ASCII letters/digits, `_` or `-`, starting with a letter/digit). `project_register.id` optionally requests an ID; otherwise the node derives a name slug and numeric collision suffix. UUID-shaped new IDs are rejected. IDs are unique case-insensitively across active and retired records; forgetting a project never permits its ID to target a new directory. Existing IDs remain valid.

会话列表按需读取：`harness_sessions` 的 `limit/cursor` 控制展示摘要页。Codex 使用原生 `thread/list`；Claude 先枚举文件身份和 mtime，排序后仅解析当前窗口及溢出判断需要的头尾摘要，并保留 cwd 授权和符号链接检查；DSH 上游仍返回完整目录，Cells 先用集合核对授权成员，再分页并生成所选行的展示摘要。读取不经过 NestOS TypeScript VFS 的写事务。`harness.read.completed` 在 debug 级别记录只读查询的 operationId、阶段、返回数量和耗时，失败为 warn，不记录正文或完整参数。全局关闭先同步停止准入，释放发现注册表临界区后等待各 harness 排空。

文件基础事实投影：`GET /v1/fs/:alias/entries?fields=entry` 和 `POST /v1/fs/:alias/stat` 的 `fields: "entry"` 只返回基础属性，跳过 revision/metadata 锁和 sidecar 数据库。完整 `stat` 投影保留条件写入所需版本和 source metadata；路径授权、符号链接限制、批量数量及字节上限在两种投影中一致。驱动与节点按同一协议一起升级。

原生轮次的 activeTurnId、lastTurnId 与 lastTurnResult 由独立运行头保存，不从有界事件回放推导。长轮次超过 1024 条事件或 8 MiB 回放字节后，仍能按同一轮次补充输入、取消和核对终态；最多保留 1024 个已结算会话头，已准入的活动轮次不因回放淘汰而失去责任。该读模型不增加历史读取或公开 API，生命周期诊断继续使用原有通道。

### Harness 消息时间

原生消息可携带 Unix 毫秒 `submittedAt`、`startedAt`、`completedAt` 和失败/取消的 `endedAt`。节点在生命周期事件进入 replay buffer 前保留原生时间，缺失时记录该事件的节点接收时间；该值不来自浏览器渲染。Codex、Claude 与 DSH 可确认的持久消息完成记录保留完成时间，工具摘要透传时间字段。旧 `timestamp` 不等同于完成时间，未知历史时间不补造；客户端重连合并保留已有明确时间，显示时钟不改变原生状态。

## NestOS 固定接口与 Agent MCP 2.0

NestOS 使用 `GET /v1/capabilities` 的 `node` 描述和 `POST /v1/api/harness/<operation>`、`POST /v1/api/projects/<operation>`，请求正文为操作参数，响应为 `{ok:true,value}` 或 `{ok:false,error:{code,outcome}}`。固定 API 不依赖 MCP 插件开关。Agent 的 scope 通道统一使用 `/v1/channel/mcp`，支持 MCP 2.0 `2026-07-28` 与原生客户端的 MCP 2025 HTTP 传输；scope capability 不能调用固定 API。通道冻结上下文与消息回执保存在项目私有目录的 `session-channels.sqlite`，不写入工作区。

Agent 通道提供 session_context/report/receipt/request/response 五个工具。请求 pending 必须让出本轮，由宿主固定 API 冻结响应并续办同一个 Session；业务 acknowledge 与运输接受分开。Cells 记录精确 session/turn 状态，重启运行中变 unknown，禁止按缺回执重发。scope 轮换先核对已终结和同一 Session，再原子撤销旧 token。Codex thread 配置使用 `features.mcp_2026_07_28=true` 与扁平 `mcp_servers.cells_session`，已加载 thread 必须 unsubscribe、等待 closed、再 resume 才刷新 MCP 配置；app-server 使用 `thread_unload_delay_secs=0`。

Codex、Claude Code 和受管 DSH 的项目 profile 共同提供 `sessionChannels` 与 `workingDirectory`。三者使用相同的五个工具、scope 授权、冻结上下文、持久消息、请求响应与回执；适配器不解释看板状态。`harness_create.directory` 为项目相对目录，目录必须存在并通过项目路径授权，拒绝越界与符号链接逃逸。legacy 非项目 profile 不声明这两项能力，外部 DSH 服务也不能作为项目看板执行端。

Claude Code 通过原生 `mcp_set_servers` 接入共享 HTTP 通道，在恢复或开始下一轮前刷新绑定；配置失败拒绝启动该轮，不会显示为已成功配置。DSH 使用受管运行时加载的工具扩展，按执行中的原生 `Agent.id` 读取私有绑定，再转发到同一端点。模型参数不能选择其他 Session，绑定文件以 0600 权限原子替换，进程结束后清理；恢复与每轮提交会刷新绑定。旧 scope 关闭后旧令牌立即失效，更新绑定不会复制或重置业务状态。

### 服务环境与原生配置

Firecracker 服务的启动脚本负责创建 Codex、Claude、DSH 的原生配置目录。缺少 `sessionChannels` 或 `workingDirectory` 能力表示节点/适配器协议不支持，并不表示这些目录不存在。注册项目源码目录必须由用户准备，不能为消除错误而创建空仓库。

Cells 0.4.7 起，Claude 适配器传递 `ANTHROPIC_*` 与 `CLAUDE_CODE_*`，DSH 适配器传递 `DEEPSEEK_*` 与 `DSH_*`，包括模型和运行选项；这些选项是否受支持仍由原生 CLI 决定。受管 home、协议事件开关等内部必要设置仍由 Cells 固定，不复制其他宿主变量。环境变量值必须是 TOML 字符串，数值也需加引号。

模型凭据写入私有服务源 manifest 现有的 `[environment]` 表（例如 `/etc/nestos/firecracker/service-sources/cell-x1/service.toml`），不要提交到仓库。DSH 读取 `DEEPSEEK_API_KEY` 和可选的 `DEEPSEEK_BASE_URL`；Claude Code 读取 `ANTHROPIC_API_KEY` 或 `ANTHROPIC_AUTH_TOKEN`，以及可选的 `ANTHROPIC_BASE_URL`。不要为同一凭据同时设置两个冲突的认证变量。原生配置文件分别由各 harness 的 `home` 指定。Cells 配置的 `[[harnesses]]` 没有任意 `env` 字段；受管 DSH Web 的传输令牌由 Cells 自动生成，与模型 API key 独立。

更新服务源 manifest 后，停止服务、重新 install 同一服务源并启动服务，使新环境进入 guest；只重启 VM 不会重新导入 manifest。仅替换共享的 Cells 可执行文件时，重启 guest 加载新程序即可，无需重新安装服务源。

可以用本地模型 fixture 验证已安装的 Claude Code；DSH 验证真实运行时创建与扩展转接。两者都覆盖工作目录、共享消息回执及同一 Session 的 scope 轮换，不访问外部模型：

```bash
cargo build
node ../../tools/temporary-process/node/cli.mjs run --scope claude-channel-proof --timeout-ms 120000 -- python3 src/plugin/harness/tests/real_native_channels.py claude
node ../../tools/temporary-process/node/cli.mjs run --scope dsh-channel-proof --timeout-ms 120000 -- python3 src/plugin/harness/tests/real_native_channels.py dsh
node --test scripts/tests/dsh-channel.test.mjs
```

真实原生验收脚本 `src/plugin/harness/tests/real_channel.py` 需要已安装 Codex CLI。通过 temporary-process CLI 在同一有界作用域运行，验证发现、上下文、不可变请求响应、卸载续办及原 turn 历史；模型请求只到本地拒绝 fixture，不调用外部模型。


### Node resource status

Authenticated `GET /v1/node/status` returns version 1 system CPU sampling (100 ms), available parallelism, load averages, memory, and filesystem capacity for readable exports. Export paths, file contents, credentials and process arguments are excluded. Anonymous requests are rejected. Filesystem capacities describe the backing filesystem, not directory sizes, and must not be summed across exports.

`harness.activeSessions` counts active Cells-managed sessions visible to the caller, including pending interactions, without scanning history or starting native runtimes. Project runtimes are filtered by owner, harness authorization and readable exports. Unknown adapter counts use null. `loadedRuntimes` counts loaded adapters, not active sessions. Inside a VM system values describe the guest; container resource accounting is not a cgroup quota report.


### Project isolation mode

`[projects].isolation` defaults to `"bubblewrap"`. Explicit `"none"` runs project harnesses, project commands and process API commands directly as the Cells service user in the current OS (for example inside a dedicated Firecracker guest), using the real project directory and installed package tree. It does not launch anything on a VMM's physical host. Codex/Claude/DSH remain managed child processes; DSH web starts on demand on loopback with a random port and its own transport token.

```toml
[projects]
root = "/home/agent/.local/share/cells/projects"
isolation = "none"
```

Native mode advertises `executionModel="trusted-cooperative-host"`, `workspaceConsistency="cooperative"`, `readOnlyEnforcement="none"` and `pathModel="host-mapped"`. File APIs retain export/project grants and revision checks, but process access is governed by the service user's OS permissions; project read-only flags are not kernel process isolation. Network namespaces and filesystem remapping are not applied; network access follows the node/VM's network policy. Extra mounts must already identify the same physical directories at their native locations, and execution-profile mounts must have identical source/target paths; unsupported remapping is rejected as `NATIVE_MOUNT_REMAP_UNSUPPORTED`. Directory pins, process cancellation, owned process-group cleanup and service shutdown remain in effect. Switching modes does not rewrite native conversation history or its stored working directories.

For Cells-managed DSH, unsupported SOCKS `ALL_PROXY`/`all_proxy` values fall back to an explicitly configured HTTP(S) proxy; without such a fallback the unsupported setting is omitted. This adaptation is local to DSH child processes. Other harnesses retain their original proxy settings, and URLs/tokens are not logged.

Session channels accept project-relative `cwd` values (for example `_nestos/kanban/conversations/run`). Cells resolves them using the registered project root and `isolation`, so callers do not construct namespace or guest paths. Version 1 is advertised as `projectChannelPaths: 1`; clients retain the legacy virtual prefix for older nodes, and updated nodes still accept authorized legacy paths. Directory traversal and symlink escapes are rejected. Cells owns a separate internal MCP listener, default `127.0.0.1:8788`, while NestOS uses the external API listener (for example guest `8787`, host-forwarded `18787`). No internal endpoint configuration is required. The internal router exposes only `/v1/channel/mcp`, authenticated by the original scope token and project authorization. The external MCP route remains a compatibility alias; new native sessions always use the internal listener. Optional `[plugin_options.mcp] listen="127.0.0.1:8788"` changes the loopback bind; `:0` chooses a free port for embedded/test instances. Non-loopback binds and occupied ports fail startup explicitly. The listener starts before native-session recovery and stops after harness shutdown. Runtime address injection overrides legacy saved endpoints during both new sessions and resume without changing scope, token, snapshot, messages or receipt identities. Endpoints are excluded from channel immutability checks; snapshot and cwd remain immutable. `projectChannelEndpoint: 1` tells SDKs to omit the caller endpoint. Legacy `[projects].channel_endpoint` and caller endpoint fields are accepted for compatibility but do not override the active internal listener. Both namespace (`network=true`, shared network namespace) and direct VM execution use this transport.

`projectContexts: 1` supports selected related projects on this Cell. A channel open may carry `contextProjects: [{projectId, revision}]` (1–16 distinct authorized projects, including the channel's primary project). Cells returns `projectContext` and publishes the same immutable `project-context` section through `session_context`. Each entry carries the registered project ID, revision, and runtime directory; callers cannot inject this reserved section or guess host paths. Namespace harnesses mount the selected related projects read-only at `/projects/<id>`; native mode resolves their pinned physical directories and retains its existing cooperative execution model. The exact selection is recovered by channel working directory or bound native session ID and reauthorized before harness access. Session event subscriptions may include `sessionId` so their event stream follows the same runtime context. Changing a project revision or directory identity prevents reusing the old context.

Virtio-fs directory identity uses the mount source, inode and birth time instead of the guest's temporary device number. Existing numeric-device records remain valid only when the current filesystem is verified as virtio-fs and inode/birth time match. Other filesystems retain device checks; newly recorded virtio-fs identities also reject mount-source changes. The authorization resource fingerprint uses the same stable filesystem identity. Existing connections need one explicit fingerprint update when upgrading this identity format; later VM reboots retain it.

DSH model availability does not imply credential readiness. Failed native `turn/end` records appear as failed system messages with the native error code and bounded explanation (for example `MISSING_CREDENTIAL`), both in live events and after reopening history. Their stable record IDs prevent duplicate display when history replaces streamed items. Diagnostics retain the safe native error code, never the error text; an accepted prompt receipt still only confirms submission, not model success.

Codex rollout JSONL fallback reads preserve the source file and continue past damaged complete records. A returned page with damage includes `recovery: {skippedRecords, skippedBytes, nulRecords, invalidJsonRecords, invalidRecordRecords, firstOffset, lastOffset}`; offsets are source byte positions for the returned page. Invalid JSON, NUL-bearing damaged lines and non-object records are counted separately. Parsing resumes only at the next newline, never at arbitrary JSON inside a damaged payload. Lost records clear inherited turn context; an unfinished trailing line remains pending and is not diagnosed as permanent corruption. Existing read/item size limits remain enforced. Recovery diagnostics contain only counts, offsets, a correlation identity and elapsed time. This is read recovery, not repair of the native log or permission to resume/replay execution.

### Durable harness execution recovery

Cells owns execution identity recovery across daemon restarts. Before native turn admission it records request/session identity under the configured harness home's private `.cells/executions/` directory, scoped by installation or project owner/profile. After admission it persists the exact turn ID. No prompt, attachment body, token or transcript is stored in this ledger. Back up this directory with the native home; it is not a disposable cache.

Startup marks unfinished records from an earlier node epoch as unknown. Session reads reconcile exact native terminal evidence first; unmatched interrupted turns are exposed as `session.executionRecovery.interruptedTurns` with `reason=CELLS_RESTARTED`, the original request and turn IDs, previous epoch and recovery time. This is an interruption proof, not a fabricated terminal result or permission to replay. The client may release the matching old queue barrier only after fresh native inspection positively proves an unloaded, unowned, unlocked session. Unknown admission and old executions without a durable proof remain blocked for explicit reconciliation. Native protocol receipts retain their existing epoch fencing.


### Native queue ownership and recovery

`projectHarnessQueue: 1` and `projectHarnessRecovery: 1` advertise node-owned queues and recovery. The authenticated fixed APIs are `/v1/api/projects/harness_queue` (read/enqueue/edit) and `/v1/api/projects/harness_recovery` (register/inspect/recover). They are not agent MCP tools and do not require an application view.

Queue state, operation identities and recovery receipts live in the private project SQLite store, isolated by principal and project. Queue aliases from different clients share the canonical profile/Session queue. Migration preserves existing acceptance identities and pause state; conflicting nonempty queues require explicit resolution. Client-state CAS cannot overwrite a migrated queue.

The node persists claims before native dispatch, owns background subscriptions, waits for exact turn/command completion, and continues without NestOS or browser processes. Restart reconciliation checks the persisted native execution identity, live runtime and writer lock; unknown execution is never classified as completed or automatically resent. Recovery and its success receipt commit atomically. Rust transition rules are separated from storage and runtime adapters; clients consume the fixed protocol instead of maintaining another recovery authority.

执行链追踪：HTTP trace 通过 `core::trace::spawn` 显式传入 Harness 后台执行；原生 RPC 回执保留提交时上下文，不能继承长活 reader 的启动请求。队列项由服务端保存经过校验的 traceContext，显式重试绑定新请求，恢复保留原 trace 并建立新的 child span；客户端不能伪造此字段。原生终态由实际活动许可关联到原 operationId/traceId。跨重启仍以稳定 operationId、attemptId、requestId 和正式回执核对，不靠 trace 决定权限或重复执行。历史无追踪上下文的队列在首次领取时建立并保存新追踪，不能补造原始浏览器链。


### Superseded task channels

A native conversation can outlive the task scope bound to its directory. Resuming or refreshing that conversation disables its revoked `cells_session` MCP capability rather than inheriting the active scope of another Session. The successor's binding, token and execution record remain unchanged. Codex explicitly disables the persisted server; Claude and DSH remove its routing. Ordinary owner-authorized agent servers remain available. This does not reactivate a closed scope or replay a previously rejected instruction.


### Cells 权威项目草稿与本机发现

`projectDrafts: 1` 的固定 `project_draft` API 管理当前项目草稿的 open/save/begin/reset、分块附件、回执核对与 promotion/resolve。草稿 UUID 与后继 UUID 由 Cells 生成；仅真实原生接纳允许转正，原生历史不复制到草稿表。httpd 通过节点协议使用同一当前草稿，不再为远程项目创建本机草稿。NestOS Agent/Flow 正式 Session 由宿主核验持久提交后以固定 submissionId 确认退休。旧 httpd 远程草稿不迁移。

会话发现读取本机 profile home：Codex 只读 `state_<version>.sqlite`，Claude 读取 projects 历史，托管 DSH 读取 storages/session_projcache/sessions 与 workspace 归档元数据；不存在本地索引时保留原生查询。项目根目录及全部子目录均纳入归属，匹配以路径分量为界。发现不启动本地执行器、不创建或续用 Session；续用保留原 cwd，隔离启动器通过授权源路径挂载提供可达性。原生控制、实时状态与执行回执仍走原生接口；本地索引不代表任务已完成。


Codex 的新建配置与后续会话 channel 配置使用同一显式基线，无任务 scope 时将 cells_session 禁用；首次输入不因缺失缓存而卸载尚未持久化的空 thread。`channel.native.configure` 记录 compare/rebind、baselineCached、结果及耗时，native 回执补充 thread/unsubscribe。已知未加载与不存在的原生错误分别保留 HARNESS_SESSION_NOT_LOADED / HARNESS_SESSION_NOT_FOUND，不输出原始异常、配置或凭据。原已失败且未接纳的输入仍保留核对事实，不自动重发。

### 首条内容统一提交

节点通过 `projectDraftFirstInput: 1` 声明首条内容统一提交。`project_draft` 的 `submit` / `submission` 使用稳定 operationId、draftId、profileId；只有 submit 携带首条内容、附件和模型选择。Cells 负责原生创建和首次接纳，确认接纳后才与草稿转正同事务发布原生映射和统一回执。明确拒绝后删除已确认的空会话；未知结果仅查询原回执，不重发内容。旧失败空会话在打开草稿时退休，原客户端命名空间阻止迟到写入复活失效绑定。
