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
- 默认 stateDir 首次升级时安全迁移旧 SQLite 状态库并保留源数据。

### 不包含

- 一次调用执行多条子命令（批量）。
- launchd 守护类型的实现（接口预留，本期探测不到即明确报错）。
- 删除旧状态库或附件（升级只复制 SQLite 快照，保留源数据）。
- channel 内既有命令（`/new`、`/reset`、`/move`、`/cancel`、`/status`、`/help`）语义变更。
- 日志远程上报、结构化解析、按大小切分。

## 已知约束

- `super add`/`super update` 不暴露按服务指定日志路径的参数（stack 里存在 `stdout_logfile`/`stderr_logfile` 字段，但默认 null），服务日志实际写在 `~/.super/logs/<id>.out|.err` 且不轮转；因此 oco 的日志读取只依赖自持文件，Super 那份捕获只是副产品。
- 探测可用的 Super 数据面：`super export --format json` 给出全部程序的 `name`/`command`/`args`/`cwd`；`super info <program>` 给出 `State:`/`PID:`/`Full Cmd:`/`CWD:`；`super list` 给出程序名与 PID。三者都是本机 CLI 调用，没有稳定的 JSON 状态接口。
- `start`、`run` 与 `check` 在注册前经统一注册门协调；OS/SQLite 独占租约按真实 Bot UID 隔离，持有到绑定完成及 channel 服务停止。旧 state 库 UID 仅是迁移候选，不能证明 token 身份；只有本次 Octo 注册响应中的真实 UID 能建立 token 绑定。
- gate SQLite 事务串行化注册请求的发布、完成证据和恢复；Bot 独占租约使用每 UID 的 SQLite `BEGIN EXCLUSIVE` 连接，进程退出（包括 SIGKILL）即释放。SQLite 文件会持久存在，文件存在不代表锁仍被持有。新协议 pending gate 在 holder 退出且新进程成功取得对应 SQLite gate lease 后可恢复；旧协议 pending 请求若无本次完成证据默认 fail closed，未派发 gate 在 owner 退出后可安全回收。唯一恢复例外是显式 `start` 的受控升级（默认状态迁移，或当前配置 stateDir 已有有效 `channel.sqlite` 的首次绑定）：必须匹配当前 API+token 指纹，在新注册进程租约与候选 Bot 租约持有期间，以数据库 UID 为候选完成同 Bot 旧 channel/重启源的受控 quiesce，并再次确认旧 gate 身份不变且 holder 已退出，才可隔离旧尝试并建立新尝试；真实注册响应仍须匹配候选 UID 才使用旧数据，不从 UID 推断 token 绑定。已绑定 Bot 的普通 `start` 没有旧锁或待恢复门时只依赖新租约，不做全局旧版扫描。
- 旧版 PID 锁只在显式 `start` 升级中处理：默认状态迁移，或对当前配置 stateDir 中有效数据库的首次绑定（自定义 stateDir 与无旧 source 的默认目标均不复制/覆盖数据库）。必须核实用于接管的数据库 UID、精确锁 inode、对应监督程序来源，并完成跨 checkout/AOT 的同 Bot 旧 CLI contender 扫描。`run` 不查询 Supervisor，只作本机可识别 channel CLI 进程的只读扫描，并依赖精确 Bot SQLite 租约阻止新协议重复实例；`check` 可只读核验本机进程与 Supervisor。二者都不停止旧 channel；旧活动来源身份未知或扫描不完整时拒绝注册并保留原数据和锁。已知不同 Bot UID 可排除；相同 API+token 指纹是正向证据，指纹不匹配不能单独证明是不同 Bot。
- 当前配置 stateDir 已有 SQLite 状态库但 `meta` 表或 `meta.bot_uid` 行缺失时，视为 UID 未知而非直接损坏：不得从 `session_context_ledger` 或其他表猜 UID；必须以 `undefined` 候选做本机只读旧活动核验，通过后才可发送真实注册请求，并保留原库全部表和行。未知 UID 不允许自动接管旧 channel 或恢复旧 pending gate；发现活动旧 channel、无法核验或无法安全串行注册时仍 fail closed。`meta` 对象类型/列结构错误、`bot_uid` 值为空/非文本/重复均拒绝。该规则只适用于当前目标状态库，必需迁移的旧 source 仍必须有有效 `meta.bot_uid`。
- 服务运行期输出全部经 `console.log`/`console.error`；`src/omp/process.ts` 的 watchdog 直接写 `process.stdout`（协议标记），不得被日志层包装。
- 配置含 `botToken` 时文件权限必须为 `0600`（现有 `loadConfig` 校验），迁移必须保持该权限。

## 关键决策

| 决策 | 选择 | 理由 |
| --- | --- | --- |
| `oco` 归属 | `package.json` 的 `bin` 增加 `"oco": "src/cli.ts"`，安装用 `bun link` | 一个程序两个名字，零分叉；`~/.bun/bin` 已在 PATH；软链跟随工作树，与 Super 启动的是同一份代码 |
| 守护进程识别 | 新增 `src/runtime/supervisor.ts`，`SupervisorTarget` 抽象 + 本期 `kind: "super"`；自动探测，不接受服务名参数、不读 channel 配置 | 部署姿势属于机器环境，不是 channel 配置；写进配置会让同一份代码换机器就要改配置 |
| 启动动词 | `start` 是唯一的服务进程入口（原 `serve`），`run` 是不参与守护进程的调试入口 | 两个前台动词语义靠"是否参与守护进程"区分；守护进程 Stack 与 launchd 运行 `start`，调试用 `run` |
| 重复启动 | 注册门串行化请求与恢复；每 Bot SQLite 进程租约串行化该 UID 的服务实例；只在显式默认状态升级且证据完整时受控归档旧锁 | 同 Bot 在线实例不得被重复注册切断；普通 `run`/`check` 不执行升级接管；其他 Bot 的锁文件不阻挡已知 UID 的升级 |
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

- `start`、`run` 与 `check` 共用注册门。gate 记录按文件身份与持有者实例核验；成功响应 UID 与 `{attempt, fingerprint, botUid}` 完成证据持久化后才能确认尝试。`rememberBotUid()` 只记录本次真实响应，既有 UID 映射和旧库 UID 都不能冒充完成证据。
- gate SQLite `BEGIN IMMEDIATE` 串行化派发、完成和回收；每 Bot 另持有独立 SQLite `BEGIN EXCLUSIVE` 租约。新协议 pending gate 只有在原进程退出并释放 SQLite process lease、当前进程取得对应 gate lease 后才可恢复；未派发 gate 也可安全回收。活锁、未知状态、文件身份变化均拒绝。旧协议 pending 无完成证据默认拒绝；唯一恢复路径是显式 `start` 受控升级（默认状态迁移或首次绑定现有配置数据库），并且仅在当前指纹精确匹配、持有新注册进程租约与候选 Bot 租约、受控 quiesce 已证明同 Bot 旧 channel 及重启源停止、旧 gate 快照未变且 holder 已退出后，才原子回收旧尝试并建立新 gate。`run`/`check` 不使用此例外。
- 已知 token 绑定、迁移候选 UID 或现有配置数据库 UID 必须先取得该 Bot 租约并持有到绑定及服务结束。仅 `start` 可迁移未完成的默认旧状态，或在自定义 stateDir/无旧 source 的默认目标已有有效数据库时以只读 UID 候选完成首次受控绑定；在接触旧 PID 锁前先获取新租约，再核实数据库 UID 和精确锁 inode。只有旧启动源已禁用、扫描能完整识别目标 OS 账号内所有已知旧 CLI/AOT 命令并在停止前后确认无额外同 Bot contender，才归档该锁；其他 Bot 的锁不参与。旧库 UID 是候选，不证明 token 身份，真实注册响应必须匹配候选；未知 token UID 不以候选猜身份。


- `start`：守护进程 Stack 与 launchd 运行的就是它。启动时以自身 PID 走一次守护进程探测；命中即注入重启端口，聊天内 `/restart` 与 `channel_control.restart` 因此可用（自迭代路径）；未命中则不注入端口，服务对这些请求回复"未检测到守护进程，无法重启 channel"。
- `run`：不探测守护进程、不注入重启端口；重复启动拒绝、日志与锁行为与 `start` 相同。调试时不会因为一次 `/restart` 而重启生产实例。

### 旧版状态与锁升级

- 迁移只复制 SQLite 一致性快照并记录源指纹/阶段，源库、提交的 WAL 与已归档旧锁均保留；目标存在但没有匹配迁移日志、源库变化、UID 冲突或迁移中断不符合日志证据时拒绝覆盖。迁移期间候选锁由 CLI 注册门连续持有至真实 API 响应。候选 UID 不匹配已有可信 token 绑定时在发请求前拒绝；真实响应 UID 与迁移 UID 不一致时不把旧数据归到该身份。
- 自动接管仅用于显式 `oco start` 的默认 state 升级，或首次绑定当前配置 stateDir 中已有的有效 `channel.sqlite`（包括自定义 stateDir 与无旧 source 的默认目标）。后者仅只读读取当前数据库 UID 作为候选，不复制、合并或覆盖该库；只有实际 API 注册响应 UID 与候选一致时才可使用其记录。必须证明旧锁记录与该数据库 Bot UID 一致、旧启动来源可由当前监督器精确识别并已禁用，且 Bot-scoped contender 扫描在停止前后均未发现额外同 Bot 旧 CLI。扫描只将 executable 位置的 `oco`/`omp-channel-octo`、Bun runtime 的实际 `src/cli.ts` 脚本入口（或直接执行的该脚本），以及 OCO 版本化 AOT bundle（manifest 与配套 runtime 资产）中的 executable path 视为 channel CLI；普通 shell、agent/runtime 或工具进程参数仅提及这些名称/路径不构成候选，也不阻断扫描。旧版无 `--config` 时按旧默认 `~/.config/omp-channel-octo/config.json` 与旧 state 路径映射 `meta.bot_uid`。对已确认的 channel CLI，无法读配置/数据库、多个身份冲突或自定义 bundle 无法归类都不能视为无 contender，必须拒绝。旧协议 pending 注册门若无本次完成证据，也必须精确匹配当前 API+token 指纹；只有新注册进程租约、候选 Bot 租约已持有，受控 quiesce 证明对应旧 channel 与监督重启源停止，且门快照未变、原 holder 已退出后，才允许切换到新注册尝试。进程表快照不能约束未来非协作启动；不停止其他 Bot/runtime 任务、不归档或删除未经证明的锁。
- 监督器与旧进程的 HOME 仅取自命令中的 HOME assignment 或该进程账号 home；配置路径只接受明确 `--config` 或该 HOME 下的旧默认配置。不得从 `statePath` 的目录层级反推 HOME；自定义 stateDir 缺少可验证配置映射时 fail closed，不猜测为默认 `~/.local/state/omp-channel-octo/`。
- 普通 `oco run` 不执行未完成旧库迁移，也不查询 Supervisor；未绑定 token 时只读扫描本机可识别旧 CLI 进程，已知 UID 时由精确 Bot SQLite 租约拒绝并发。`oco check` 只注册并验证，注册前可只读核验本机进程与 Supervisor；两者都不调用旧 channel 接管或停止现有服务。已绑定 Bot 的普通 `start` 依赖新协议 Bot 租约，不做全局旧版扫描。升级失败保留 source DB/WAL、目标和原锁，修复对应受监督启动源或等待已识别的同 Bot contender 退出后再显式 `start`。进程表快照不能约束未来非协作旧启动，因此不承诺绝对 quiescence。
- 每次旧版扫描共享一个读取截止时间：使用配置的 `startupTimeoutMs`，未配置时使用 watchdog 默认启动预算 30 秒；全局 `ps` 与候选进程 HOME 批量核验共用该预算。超时、命令错误或输出不完整都 fail closed，不得当作空进程表。一次注册预检已完成但未取得 Bot 锁时仍复用其结果，不重复做全局进程扫描；受控接管停止前后仍分别重新扫描。
- 新协议 pending gate 在原 holder 进程退出后可用 SQLite process lease 自动恢复；旧协议 pending gate 若没有本次请求的绑定完成证据，普通 `run`/`check` 及非升级 `start` 均拒绝重试。仅显式 `start` 的默认状态迁移或现有配置数据库首次绑定，可在同 Bot 旧 channel/监督重启源经 `quiesceLegacyChannels` 受控停止、当前 fingerprint 精确匹配、新注册进程租约和 Bot 租约持有、旧 gate 快照未变且原 holder 已退出后，隔离旧尝试并建立新 gate；旧库 UID 不构成 token 绑定证据。若身份无法确认、holder 仍活或状态未知、quiesce 失败，保留旧门且不发注册请求。进程快照不能阻止未来非协作旧启动，不承诺绝对 quiescence。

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
| 前台 `start`/`run` 与常驻实例并存，或旧版锁/启动源/同 Bot contender 无法完成证据核验 | 拒绝迁移/注册并保留旧状态与锁；普通 `run`/`check` 不停止旧 channel。仅 `start` 默认迁移或现有配置库首次绑定在精确监督源与两次完整 contender 扫描通过后可归档锁；未知或未来非协作启动不视为安全 |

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
- `start`/`run` 与 `check` 的同 Bot 实例受持有期 SQLite 租约约束，另一个 OS 进程持锁时拒绝；SIGKILL 后 lease 由 SQLite 自动释放，数据库文件持续存在不表示仍锁定。新协议 SIGKILL 留下的 pending gate 在重新取得进程 lease 后可恢复；旧协议 pending gate 无完成证据时默认 fail closed，仅显式 `start` 默认状态升级或现有配置数据库首次绑定，在当前 fingerprint 精确匹配、取得新注册进程租约与候选 Bot 租约、受控停止同 Bot 旧 channel 及监督重启源、旧 gate 快照不变且原 holder 退出后可建立新尝试，不能用旧 UID 推断 token 身份。`run` 与 `check` 不迁移未完成旧状态或停止旧服务。旧 PID 锁须以 database UID、inode、监督源和跨 checkout/AOT 的同 Bot contender 证据核验，其他 Bot 锁不阻挡已知 UID 升级；未知/不完整证据 fail closed 且保留旧数据、已提交 WAL 与锁。进程表扫描是有限快照，不能约束之后启动的非协作旧版，不能宣称绝对 quiescence.

## 未决事项

无。
