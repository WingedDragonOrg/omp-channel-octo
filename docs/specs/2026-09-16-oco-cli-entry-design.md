# oco 入口与本机运维设计

日期：2026-09-16

## 背景与目标

channel 的日常操作目前散落在四处：`bun run src/cli.ts serve --config …` 启动、个人脚本 `restart.sh` 重启、`super` 客户端看状态与日志、`bun run test:preview-card` 发真实预览卡。其中重启脚本依赖部署方在 channel 配置里写死守护进程命令（`restart.command`），日志只有守护进程自己那份捕获。

目标：提供一个短入口 `oco`（`omp-channel-octo` 的别名，同一程序、同一 help），把跑服务、重启、看状态、看日志、发验收卡收进同一 CLI；守护进程与程序名由 oco 自己识别，不写进配置、不需要在命令行指定；服务运行日志由服务自持并落在 `~/.oco/logs/`。

## 范围

### 包含

- `package.json` 增加 `"oco": "src/cli.ts"` 别名与 `bun link` 安装步骤。
- 命令面：`start`、`run`、`check`、`restart`、`status`、`logs`、`test --card`、`launchd install|uninstall`、`help`。
- 守护进程探测抽象：本期实现 `super` 类型，按 PID 或 checkout 上下文自动识别程序名。
- 服务自持日志：`start`/`run` 把自身控制台输出追加到 `~/.oco/logs/channel-YYYY-MM-DD.log`，启动时清理 14 天前的文件；`oco logs` 读同一目录。
- 默认配置路径迁移到 `~/.oco/config/config.json`；`~/.oco/{config,logs}` 布局。
- 移除 `restart.command` 配置项，聊天内 `/restart`、`channel_control.restart` 与 `oco restart` 共用探测。
- launchd plist 的 stdout/stderr 路径改到 `~/.oco/logs/`。
- 删除 `restart.sh`；同步主规格、`AGENTS.md` 与运维 skill。

### 不包含

- 一次调用执行多条子命令（批量）。
- launchd 守护类型的实现（接口预留，本期探测不到即明确报错）。
- 状态目录迁移：SQLite 与附件仍在 `~/.local/state/omp-channel-octo`。
- channel 内既有命令（`/new`、`/reset`、`/move`、`/cancel`、`/status`、`/help`）语义变更。
- 日志远程上报、结构化解析、按大小切分。

## 已知约束

- `super add`/`super update` 不暴露按服务指定日志路径的参数（stack 里存在 `stdout_logfile`/`stderr_logfile` 字段，但默认 null），服务日志实际写在 `~/.super/logs/<id>.out|.err` 且不轮转；因此 oco 的日志读取只依赖自持文件，Super 那份捕获只是副产品。
- 探测可用的 Super 数据面：`super export --format json` 给出全部程序的 `name`/`command`/`args`/`cwd`；`super info <program>` 给出 `State:`/`PID:`/`Full Cmd:`/`CWD:`；`super list` 给出程序名与 PID。三者都是本机 CLI 调用，没有稳定的 JSON 状态接口。
- `start`、`run` 与 `check` 在注册前经统一原子注册门协调；可信绑定按当前 API/token 指纹定位，先独占对应 Bot；身份未知时不猜测旧状态盘中的 uid，只有确认没有在线或状态不可判定的 Bot 锁，才允许在注册门内首次注册并保存真实身份。
- 注册门记录版本化持久化当前 OS 平台与 UID、凭据指纹、attempt、持有进程及 gate 文件 dev/inode；gate 文件阶段只区分未派发与已派发待确认，绑定已落盘由 `bindings.json` 中与同 attempt/fingerprint/UID 匹配的完成证据独立证明，不需改写 gate。SQLite `BEGIN IMMEDIATE` 串行化检查、回收与创建；只有确认旧持有进程已退出且文件身份未变，未派发 gate 或具有同 attempt 绑定证据的 gate 才可回收。未知、活锁、部分记录与旧格式均拒绝猜测；绑定完成证据不能由既有 UID 映射冒认。
- 新版本的全局注册门、可信绑定与稳定 UID 锁位于当前 OS 账号 canonical home 下的共享 `~/.oco/registration/`，通过系统账号 UID/euid 校验确定，不受 `HOME`/`TMPDIR` 影响。既有 `.oco` 仅验证 owner、非 symlink 且不允许 group/other 写（可保留 `0755`），不修改其权限；注册目录和 stable lock 子目录必须私有，缺失时按 `0700` 新建，既有权限不安全则拒绝。新版本同时持有当前进程 `TMPDIR` 下的旧版兼容锁，以保护同一旧临时目录中的可见实例；无法通过当前 `TMPDIR` 找到的旧版实例不作跨环境兼容承诺。
- 服务运行期输出全部经 `console.log`/`console.error`；`src/omp/process.ts` 的 watchdog 直接写 `process.stdout`（协议标记），不得被日志层包装。
- 配置含 `botToken` 时文件权限必须为 `0600`（现有 `loadConfig` 校验），迁移必须保持该权限。

## 关键决策

| 决策 | 选择 | 理由 |
| --- | --- | --- |
| `oco` 归属 | `package.json` 的 `bin` 增加 `"oco": "src/cli.ts"`，安装用 `bun link` | 一个程序两个名字，零分叉；`~/.bun/bin` 已在 PATH；软链跟随工作树，与 Super 启动的是同一份代码 |
| 守护进程识别 | 新增 `src/runtime/supervisor.ts`，`SupervisorTarget` 抽象 + 本期 `kind: "super"`；自动探测，不接受服务名参数、不读 channel 配置 | 部署姿势属于机器环境，不是 channel 配置；写进配置会让同一份代码换机器就要改配置 |
| 启动动词 | `start` 是唯一的服务进程入口（原 `serve`），`run` 是不参与守护进程的调试入口 | 两个前台动词语义靠"是否参与守护进程"区分；守护进程 Stack 与 launchd 运行 `start`，调试用 `run` |
| 重复启动 | 注册门以稳定 SQLite 写事务串行化获取、旧 gate 回收与新 gate 发布；只有未派发或本次 attempt 已持久绑定的 gate 能安全恢复，随后按已知 UID 配对取得独占锁 | 第二个实例的重新注册会切断在线实例的 WebSocket；未知、活锁或未确认的注册结果不得自动重试 |
| 日志归属 | 服务自持：`start`/`run` 把 `console` 输出同时写终端与 `~/.oco/logs/channel-YYYY-MM-DD.log` | 不依赖守护进程的日志实现；前台运行也有文件；14 天窗口与附件清理一致 |
| `restart.command` | 删除 | 与自动探测重复；"未配置"分支不再有意义 |
| 目录 | `~/.oco/{config,logs}` | 与 `~/.super`、`~/.omp` 同风格；token 不进仓库；跨 worktree 与 checkout 移动稳定 |
| `--program` | 仅作为多候选时的逃生口，默认永远自动 | 常态不需要写程序名，歧义时不静默猜 |

## 设计

### 入口与安装

同一可执行文件两个名字：`omp-channel-octo`（既有）与 `oco`（新）。在 checkout 执行一次 `bun link`，Bun 生成 `~/.bun/bin/oco` 与 `~/.bun/bin/omp-channel-octo` 软链指向工作树；此后 `oco` 在任意 cwd 可用，且始终执行当前 checkout 的代码。Bun 会在脚本看到 `argv` 前解析软链，因此调用名只能从 shell 的 `_` 取；`_` 是这两个名字之一时 help 用它渲染，其他入口（`bun run src/cli.ts`、守护进程 Stack）回落到 `oco`，两个名字行为一致。

`package.json` 现有脚本收敛为 `check`、`start`、`launchd`（去掉 `serve`，不再有重复动词），保留为免安装路径；`oco` 是推荐入口。

### 目录布局

| 路径 | 用途 | 权限 |
| --- | --- | --- |
| `~/.oco/config/config.json` | channel 配置（原 `~/.config/omp-channel-octo/config.json`） | `0600` |
| `~/.oco/logs/channel-YYYY-MM-DD.log` | 服务自持日志 | `0600`（目录 `0700`） |
| `~/.oco/logs/launchd.out.log`、`launchd.err.log` | launchd plist 的 stdout/stderr 捕获 | 由 launchd 创建 |
| `~/.local/state/omp-channel-octo/` | SQLite、出站、附件（不变） | `0700` |

`DEFAULT_CONFIG_PATH` 改为 `~/.oco/config/config.json`。`~/.oco/config` 与 `~/.oco/logs` 由 oco 在写入前按需创建（`0700`）。

### 命令面

| 命令 | 行为 |
| --- | --- |
| `oco` / `oco help` | 打印帮助（按调用名渲染），列出全部命令 |
| `oco start [--config PATH] [--omp-command PATH]` | 前台运行 channel 进程（原 `serve` 语义），守护进程 Stack 与 launchd 运行的就是它；启动文件日志；按自身 PID 探测守护进程，探测到即提供重启端口；Bot 独占锁被存活进程持有时报错退出（退出码 1） |
| `oco run [--config PATH] [--omp-command PATH]` | 调试入口：同样前台运行 channel 进程，但不探测守护进程、不提供重启端口；其余行为（含重复启动拒绝、文件日志、steer/queue 等）与 `start` 相同 |
| `oco check [--config PATH]` | 经同一注册门及 Bot 独占保护后注册 Bot 并起停 fresh worker，不调用模型；不能取得可靠独占时拒绝注册 |
| `oco restart [--program NAME] [--timeout SECONDS]` | 探测守护程序 → `super -y restart --wait-healthy --timeout <N> <program>` → `super info <program>`，打印重启前后 PID 与状态；PID 未变化时追加一行告警。`N` 默认 60 |
| `oco status` | 打印 oco 自己的摘要：守护类型、程序名、状态、PID、运行时长、配置路径、当前日志文件；无守护进程时说明未检测到并仍打印配置与日志路径 |
| `oco logs [--tail N] [--follow\|-f]` | 读 `~/.oco/logs/` 最新日志文件末 N 行（默认 200）；`-f` 先输出尾部再跟随，跨天自动切到新文件 |
| `oco test --card` | 应用 checkout `.envrc`（存在时）后运行 `bun test <checkout>/tests/preview-card.acceptance.ts`，退出码透传；不带 `--card` 时报用法 |
| `oco launchd install\|uninstall` | 既有语义；install 生成的 plist 把 stdout/stderr 指到 `~/.oco/logs/` |

### 服务进程：`start` 与 `run`

- `start`、`run` 与 `check` 共用同一注册门。gate 初次记录写入同目录 staging 文件并 fsync 后才 hard-link 发布；记录包含当前 OS 平台/UID、API 与 token 指纹、唯一 attempt、holder PID/进程实例及 gate 文件身份。gate 文件阶段仅为 `not-dispatched` 与 `pending`：`beginRegistration()` 将完整的 pending staging 文件 fsync 后原子替换 gate，并同步目录；成功返回后才允许发送注册请求。`rememberBotUid()` 在严格取得该 UID 锁后，把 `{attempt, fingerprint, botUid}` 完成证据与可信绑定一并原子落盘，不再写第二份 gate 完成状态。既有 v1 UID 映射可用于可信 UID 锁定，但不能充当本次 attempt 的完成证据。
- gate 获取、核验、阶段替换、回收和新 gate 发布都在 `registration-gate.sqlite` 的 `BEGIN IMMEDIATE` 事务内串行执行。只有 holder 确认已退出、OS/UID 与文件身份匹配，且 gate 未派发，或绑定文件存在与 gate attempt/fingerprint/UID 完全匹配的 durable completion，才可回收；pending 可由同 attempt completion 证明绑定落盘后的中断。活锁或状态不可判定的 Bot 锁、无匹配证据的 pending、文件身份变化、部分记录和旧格式均拒绝回收。旧 gate 先原子移入唯一隔离路径并再次核对 inode/内容，绝不直接按过期路径 unlink。
- 能从当前 token 可信绑定确定身份时，先独占该 Bot 并保留锁至服务结束；身份未知时，只有确认 stable 与当前 `TMPDIR` 中没有在线或状态不可判定的 Bot 锁，才允许首次注册。绑定 gate 恢复后，各 Bot 仅核验/恢复自己的 UID 锁；另一个已知 Bot 的锁不构成全目录误拦截，旧格式锁仍不猜测回收。

- `start`：守护进程 Stack 与 launchd 运行的就是它。启动时以自身 PID 走一次守护进程探测；命中即注入重启端口，聊天内 `/restart` 与 `channel_control.restart` 因此可用（自迭代路径）；未命中则不注入端口，服务对这些请求回复"未检测到守护进程，无法重启 channel"。
- `run`：不探测守护进程、不注入重启端口；重复启动拒绝、日志与锁行为与 `start` 相同。调试时不会因为一次 `/restart` 而重启生产实例。

### 守护进程探测

`src/runtime/supervisor.ts` 提供探测与执行两层，纯逻辑与进程调用分离，便于测试注入：

- 候选来源：`super export --format json` 的程序列表（`name`、`command`、`args`、`cwd`）。
- 自进程模式（服务内触发重启）：调用方传入自己的 PID，对命令行走本 checkout CLI 的候选逐个读 `super info <program>`，PID 完全相等者即目标；无匹配即"未检测到"。
- 上下文模式（`oco restart`/`oco status`）：匹配 `cwd`（经 realpath 归一）等于本 checkout 根目录、且命令行指向本 CLI 的程序（含 checkout 路径、`cli.ts` 或 `oco` 入口）；恰好一个即目标，多个则报错并列出候选名（提示用 `--program`），零个即"未检测到"。
- 探测不到、`super` 不可执行或输出无法解析，都明确报错，不猜测、不回落。
- `restart` 的进程调用：`super -y restart --wait-healthy --timeout <N> <program>`；程序内触发的重启沿用既有方式——分离会话派生 `super -y restart <program>` 后本进程等待守护进程发 SIGTERM，既有 watchdog 告警逻辑不变。

`SupervisorTarget` 保留 `kind` 字段与"探测 → 重启 → 读状态"三个动作，launchd 等类型后续按同一形状补实现。

### 日志落盘与 `oco logs`

- `start` 与 `run` 启动时创建当天的 `channel-YYYY-MM-DD.log`，包装 `console.log`/`console.error`/`console.warn`/`console.info`：原始输出照常写终端，同时按行加 `[YYYY-MM-DD HH:MM:SS] ` 前缀写入文件；不包装 `process.stdout`/`process.stderr`，也不改动 OMP worker 的协议流。
- 跨天时后续行写入新日期的文件；启动时删除 `~/.oco/logs/` 中 14 天前的 `channel-*.log`。
- 日志目录不可创建或文件不可写时，打印一行错误并继续运行——日志失败不得阻断服务。
- `oco logs` 读取最新日志文件；`-f` 用有界轮询跟随文件增长并在日期切换后改读新文件；目录中没有任何日志文件时明确提示。

### 配置与迁移

- `config.example.json` 去掉 `restart` 块；`src/runtime/config.ts` 删除 `restartCommand`、`parseRestartCommand` 与 `restart` 键白名单项。
- `CoreService` 的 restart 端口由 cli 层注入：探测成功时提供“派生守护进程重启”的 request，探测失败时明确拒绝。聊天内 `/restart` 与 `/restart now` 允许忙时重启；`channel_control.restart` 保持空闲后触发。新进程确认旧 worker 已退出后恢复持久任务与原 session，聊天内只发送请求回执；终端 `oco restart` 仍报告 PID 与健康状态。
- 迁移步骤：创建 `~/.oco/{config,logs}`（`0700`）→ 复制现有配置到 `~/.oco/config/config.json` 并去掉 `restart` 块（`0600`）→ 更新 Super stack 的 `--config` 并 `super apply -f` → 用 `oco restart` 与 `oco logs` 验证 → 确认无引用后删除旧 `~/.config/omp-channel-octo/`。

## 错误与边界情况

| 情形 | 行为 |
| --- | --- |
| 未知命令或参数 | 打印错误与帮助，退出码 1（既有行为） |
| `super` 不在 PATH | 明确报"未找到 super 可执行文件"，退出码 1 |
| 上下文模式命中多个程序 | 列出候选名并提示 `--program`，退出码 1 |
| 重启超时或 super 报错 | 透传 super 的输出与失败，退出码非零；channel 进程仍由守护进程管理 |
| 重启后 PID 未变化 | 打印告警行，命令仍以成功退出（super 已接受重启请求） |
| `oco logs` 无日志文件 | 提示日志目录与"尚未产生日志"，退出码 1 |
| `.envrc` 缺失（`test --card`） | 按既有 acceptance 测试的环境校验报错，退出码透传 |
| 日志目录不可写 | `start`/`run` 打印一行错误后继续运行 |
| 前台 `start`/`run` 与常驻实例并存 | 注册前报错退出（退出码 1），在线实例不受影响；dead holder 的未派发 gate 或具有同 attempt durable completion 的 gate 可在 SQLite 串行事务及文件身份复核后恢复；未知、活锁、无本次绑定证据的 gate、部分记录或旧格式须先核查 |

## 验收标准

1. `bun link` 后 `~/.bun/bin/oco` 存在且可执行；在任意 cwd 运行 `oco help` 列出全部命令；以 `omp-channel-octo` 调用时帮助显示该名。
2. `oco status` 打印守护类型、程序名、状态、PID、运行时长、配置路径与当前日志文件；无守护进程时明确说明未检测到，并仍打印配置与日志路径。
3. `oco restart` 在终端自动识别程序并重启：服务 PID 变化、状态 Healthy、输出重启前后 PID；多个候选时报错并列出候选；无守护进程时退出码非零。
4. 聊天内 `/restart` 与 `channel_control.restart` 使用自动检测的端口重启 channel；启动后 `/status` 可用，任务依主规格续接，恢复成功不追加聊天通报；探测不到守护进程时明确拒绝。
5. `oco start`/`oco run` 运行期间 `~/.oco/logs/channel-YYYY-MM-DD.log` 出现带 `[YYYY-MM-DD HH:MM:SS]` 前缀的行，终端输出保持原样；14 天前的 `channel-*.log` 在启动时被删除。
6. `oco logs --tail N` 打印最新日志文件末 N 行；`-f` 跟随新增行并在跨天后接上新文件。
7. `oco test --card` 在未手动加载 `.envrc` 的 shell 中也能发出真实预览卡，退出码透传。
8. 默认配置路径为 `~/.oco/config/config.json`；旧路径不再被读取；`config.example.json` 不含 `restart` 块；含 `botToken` 的配置文件仍要求 `0600`。
9. `restart.sh` 已删除；`AGENTS.md`、主规格与运维 skill 不再引用它，且 `oco restart`/`oco status`/`oco logs` 为其记载的操作路径。
10. `oco run` 启动的进程不提供重启端口：该实例里聊天内 `/restart` 与 `channel_control.restart` 回复"未检测到守护进程，无法重启 channel"；`oco start` 由守护进程拉起时同一请求可用。
11. 新版本常驻实例运行时，即使另一调用的 `HOME`/`TMPDIR` 不同，再执行 `oco start` 或 `oco check` 也必须在注册前拒绝；全过程不发生 Bot 重复注册，在线实例继续收发。异常退出后仅未派发 gate 或持有同 attempt 绑定完成证据的 gate 可在确认 holder 退出、OS/UID 与 gate 文件身份一致并经过 SQLite 串行回收后恢复；未知、活锁、旧格式和未确认注册结果均不得自动接管。

## 未决事项

无。
