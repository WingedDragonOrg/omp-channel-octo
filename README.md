# omp-channel-octo

通过 Octo 私聊、群聊和 CommunityTopic 子区操作本机 [Oh My Pi（OMP）](https://github.com/can1357/oh-my-pi) 的常驻服务，使用 TypeScript 和 Bun 实现。

服务主动连接 Octo，通过 stdio RPC 启动独立的 OMP 子进程。每个聊天保有自己的持久会话、工作目录和模型设置，可在聊天中执行任务、追加指令、回答问题、收发文件，以及派发隔离工作区任务。

## 主要能力

- **持久会话**：会话与终端分离；支持新建、重置和保留历史的目录迁移。
- **任务调度**：按聊天和会话串行执行，多个聊天可绑定同一工作目录并行工作；新消息可并入运行中的回合，也可排队。
- **消息与文件**：流式编辑助手回复，接收入站附件和引用内容，支持语音转写及出站文件。
- **执行反馈**：展示工具、待办和子代理进度；支持交互问答卡片，也可直接用文字作答。卡片能力取决于 Octo 部署，卡片失败不阻断正文。
- **原生命令与通知**：未注册的 OMP slash 命令（如 `/autoresearch`）按独立任务原样转交 OMP 会话；扩展通知按级别标签独立投递，离线排队且跨服务重启可达。
- **持续目标**：`/goal` 通过原生结构化 RPC 管理目标；支持创建时 token 预算、跨回合续跑、暂停恢复及在途目标的重启续接。
- **评估优化**：`/ratchet [流程与目标]` 启动 OMP 原生评估与优化；输入、评分器和计划的原生审批经聊天问答展示。
- **旁路问答**：`/btw <问题>` 通过原生 RPC 读取当前聊天会话上下文，主任务运行时立即发起，问题与完整答案独立投递。
- **群组上下文**：注入群与子区说明、增量聊天历史，按会话记录已读取的位置。
- **成员与点名**：每条新任务和 steering 获取当前群或子区成员信息；普通回复可生成结构化 @成员提醒。
- **隔离子区**：为子区创建 git worktree，派发任务，并通过 Worktrunk 合并和清理工作区。
- **PR/MR 引用**：显式启用外部决策服务后，判断子区对话里的直接工作对象，并将去重后的 PR/MR 链接持久保存到宿主 `thread-info.references`。
- **Loop 任务感知**：全量快照绑定 workspace；仅已有子区路由或 owner/Bot 的 member 指派 task 进入 agent，其他无路由任务只推进快照；已关联变化直达子区。
- **恢复与投递**：SQLite 持久化任务、问题及出站队列；重连后恢复投递，已开始的任务不会因重启自动重跑。

## 安全边界

OMP 以 **yolo 模式**运行，channel 不增加逐次操作审批，也不是沙箱。助手具备运行账户的本机权限；请只在可信机器上使用，并谨慎开通群聊。

- 私聊与聊天命令仅供 owner 使用。
- 群聊和子区必须在允许列表内。已开通聊天中的其他成员可通过结构化 `@Bot` 发起任务、回答待处理问题，但不能执行聊天命令。
- owner 默认也需要 `@Bot`；只有服务端的群级免 @ 设置生效时才豁免。成员始终需要 @ 才能发起普通任务。
- 群内助手回复对成员可见，包括任务要求助手读取并回复的文件内容。
- 同一个 Bot 只运行一个服务实例，避免连接和事件消费互相争抢。

建议在首次启动前配置 `ownerId`。未配置且没有已保存的 owner 时，**首个有效私聊发送者会认领 Bot**；该条消息只完成认领，不执行任务。

## 环境准备

必需：

- [Bun](https://bun.sh/)，用于安装依赖和运行服务。
- 已安装、配置好模型凭据且可在本机正常使用的 OMP；默认从 `PATH` 查找 `omp`。
- 由 Octo BotFather 创建的 **User Bot** 及其 token。需要群聊能力时不能使用仅支持私聊的 `app_` App Bot。

可选：

- **Worktrunk**：提供隔离工作区创建、合并及清理。宿主使用本机可执行的 wt，命令兼容性由 wt 自身判定；缺少 wt 时创建回退到 `omp worktree add`，清理回退到 git，合并需先安装 wt。
- **octo-cli**：服务可为每个 Bot 配置独立 CLI 身份，使助手能以该 Bot 调用更多 Octo 接口。
- **Super**：托管常驻进程，并提供 `oco status`、`oco restart` 所需的守护进程识别与操作能力。

## 快速开始

在仓库目录安装依赖并注册 CLI：

```sh
bun install
bun link
```

`oco` 与 `omp-channel-octo` 是同一程序的两个入口。确保 Bun 的 bin 目录在 `PATH` 中。

创建私有配置文件；已有配置时直接编辑，不要覆盖：

```sh
mkdir -p ~/.oco/config
cp config.example.json ~/.oco/config/config.json
chmod 600 ~/.oco/config/config.json
```

按 [配置模板](config.example.json) 设置 API 地址、凭据来源和允许群列表，并建议添加 `ownerId`：

```json
{
  "apiUrl": "https://im.deepminer.com.cn/",
  "botTokenEnv": "OCTO_BOT_TOKEN",
  "ownerId": "你的 Octo 用户 ID",
  "allowedGroupIds": [],
  "ompCommand": "omp",
  "sessionsDir": "~/.oco/sessions",
  "groupHistory": { "enabled": true, "maxMessages": 50 },
  "attachments": { "enabled": true, "maxBytes": 26214400 },
  "ask": { "timeoutMs": 21600000 }
}
```

在启动环境中提供 `OCTO_BOT_TOKEN`，例如通过本机私有环境文件或守护进程的环境配置注入。也可在私有 JSON 配置中使用 `botToken`，此时必须删除 `botTokenEnv`；两者不能同时配置。不要把 token 写入仓库或聊天。

在**尚未运行同一 Bot 实例**时检查配置并前台启动：

```sh
oco check --config ~/.oco/config/config.json
oco run --config ~/.oco/config/config.json
```

`check` 会真实注册 Bot 并验证 OMP fresh worker 的启动和停止，不调用模型。**不要把它当作在线服务的存活探针**：重新注册可能影响正在运行的 Bot 连接。`check` 只在系统临时目录中创建隔离工作目录，不会创建或迁移状态目录。

`run` 用于前台调试，不参与守护进程探测。确认可用后，用守护进程托管 `oco start --config ~/.oco/config/config.json`，并在启动常驻实例前停止前台实例。守护进程必须有自己的凭据环境，不能依赖交互终端里的变量。

### 首次聊天

1. 私聊 Bot；若未预设 owner，先完成认领，再发送任务。
2. 用 `/new ~/workspace/your-project` 绑定已有项目目录。
3. 发送任务描述；任务运行时继续发消息，默认会并入当前回合。
4. 群聊中使用客户端真正的 @ 提及，例如 `@Bot /status`。未开通的群里，owner 可按提示发送 `@Bot 开通本群`，授权立即生效并持久保存。开通父群也覆盖其子区；单独开通子区仅覆盖该子区。

## 聊天命令

以下命令仅 owner 可用。群聊和子区还需满足允许列表与 @ 规则。

| 命令 | 用途 |
| --- | --- |
| `/new [目录]` | 创建新会话；回执显示会话、目录及可查询到的实际模型。 |
| `/reset [目录]` | 重置为新会话，保留旧历史文件。 |
| `/move <目录>` | 通过 OMP 原生迁移保留当前会话 ID、历史与附件。 |
| `/fork [子区名称]` | 即时将当前主群/子区的已落盘上下文分叉到同父群的新子区；独立 session，共用当前目录，源任务继续。 |
| `/tan <用户请求>` | 在同父群创建继承当前已落盘会话的独立子区，并在那里执行请求；源任务继续，文件目录共享。 |
| `/thread <任务>` | 在群内交由助手按项目与耦合程度创建隔离子区，工作区和背景就绪后派发任务。 |
| `/bind loop <url\|workspace_id\|workspace_name\|workspace_slug>` | 在已开通主群绑定 Loop workspace；名称或 slug 完整匹配，存在歧义时使用 ID。 |
| `/thread model [选择器\|clear]` | 主群查询、设置或清除所属子区默认模型；只影响子区下一次 worker 启动，主群自身模型不变。 |
| `/thread merge [补充说明]` | 单项目及 separate 子区由宿主合并，独立进度卡展示已确认阶段、耗时和结果；成功回执与终态卡投递后归档。shared 多项目拒绝。沿用目录的 fork 子区仅归档 Octo，保留本地资源。 |
| `/thread remove [--force]` | 清理当前子区持久拥有的 worktree 与分支后归档；默认保护 dirty 和未合并提交，force 授权丢弃。沿用目录的 fork 子区仅归档 Octo。 |
| `/queue <文本>` | 显式追加一个排队任务。 |
| `/mode [steer\|queue]` | 查看或设置新消息的追加方式，默认 `steer`。 |
| `/switch [provider\|模型]` | 查看当前模型、下一次启动策略与全部 provider 列表；参数精确匹配 provider 时仅查询该 provider，如 `/switch openai-codex`。全局和筛选列表均最多展示 100 个模型，超限明确展示数及总数，可直接 `/switch provider/model`。其余选择器继续原生切换并保存本聊天模型：`provider/id`、模型 ID/唯一子串、`@角色`、`:level`。 |
| `/switch default` | 清除本聊天显式设置；子区重新继承主群子区默认，否则不指定模型、由 OMP 自行决定；运行中的会话不变。 |
| `/goal`、`/goal show` | 查看当前会话的原生目标、状态、用量及预算。 |
| `/goal set [--budget N] <目标>` | 创建目标并持续执行；`N` 为正整数 token 预算。 |
| `/goal pause`、`/goal resume`、`/goal drop` | 暂停后续续跑、恢复或删除目标。 |
| `/goal budget` | 查看预算；当前原生 RPC 仅支持创建时设置预算。 |
| `/ratchet [流程与目标]` | 在当前工作目录建立或复用原生评估流程，审批后持续优化；审批使用现有问答权限。 |
| `/btw <问题>` | 在当前聊天原会话上发起一次旁路问答；主任务继续，独立展示问题与答案。 |
| `/retry` | 由 OMP 重试当前会话上次失败或中止的回合；忙时作为独立任务排队。没有可重试回合时返回 OMP 提示。 |
| `/commit` | 用 OMP 原生 commit 提交当前绑定的单仓库、单 worktree 工作区；同一张进度卡持续更新原生阶段及最终 HEAD 结果。资源忙碌时拒绝。 |
| `/commit stop` | 停止本聊天当前提交；确认进程组退出后报告停止结果。已产生的提交保留，不影响其他聊天或无关任务。 |
| `/review [重点]` | 在独立 OMP 会话中审查当前工作区；`/review stop` 仅停止本聊天的审查，不影响主任务。 |
| `/interrupt` | 中止当前回合，保留 worker 与后续排队消息。 |
| `/cancel`、`/stop` | 取消当前任务并清除该聊天待执行消息；不会回滚已发生的副作用。 |
| `/status` | 状态卡：会话、目录、模型/启动策略、任务/队列/待答问题、context 占用、Git 净变更及已有 PR/MR 引用；卡片不可用时返回文本。 |
| `/restart [now]` | 经已识别的守护进程重启服务；两种写法等价，在途任务挂起，旧 worker 确认退出后沿原会话续接。 |
| `/autoresearch-history` | 导出本聊天最近一次研究运行的完整记录文件，随发随得，不占用运行中的任务。 |
| `/help` | 查看命令帮助。 |

目录参数接受绝对路径或当前账户的 `~/` 路径，可加一层引号；不展开环境变量、通配符或 shell 命令。省略目录通常沿用当前绑定，首次无绑定时使用 `~/tmp`。子区建立会话前可继承父群目录，建立后固定为自己的绑定；隔离工作区绑定优先。

模型启动策略：**本聊天显式 `/switch` > 所属主群 `/thread model` > 不传模型参数**。主群自己的 `/switch` 不会成为子区继承来源。`/thread model clear` 只删除主群子区默认，保留各子区显式设置。配置按 bot 与主群隔离、跨重启保留；变更适用于已有和新子区的下一次 worker 启动，包括普通任务及恢复、goal、commit、会话创建/重置/移动。`/switch` 与 `/status` 区分运行模型和下一次启动策略。

`/status` 不启动模型或新会话。任务运行时从当前绑定的活 OMP session 读取原生 context 占用估算、模型上限及可用比例；这不是模型供应商的精确计费 token。空闲时显示同一会话最后记录的快照和时间，并标明非实时。没有可信记录时显示未知，不把整段会话累计 token 当作 context 占用。会话文件在记录后发生变化时，历史快照不代表当前上下文。

Git 行数是 **`HEAD → 当前工作树` 的 tracked 净变化**，显示 `+N/-N`；staged 与 unstaged 不相加，无提交仓库标为空树基线。绑定 cwd 位于仓库子目录时仍统计整棵 worktree。未跟踪文件和二进制单列文件数，不计入文本行数。shared 工作区按持久项目名和实际 worktree 逐项目展示，single/separate 使用各自项目记录；普通非 Git 目录不显示伪造统计。所有 Git 查询只读，不暂存、提交或修改配置。

子区已有持久 reference 时，`/status` 同时列出 PR/MR 类型和链接；没有 reference 则不显示该区域。状态查询不扫描远端仓库，也不自动识别或绑定新引用。

未注册的 `/xxx` 输入连同参数原样转交该聊天的 OMP 会话，由 OMP 分派命令或处理正文。权限与上表一致：私聊限 owner，群内成员不能执行 slash 命令。这类输入作为独立任务排队，不并入正在运行的回合。需要立刻停止当前工作时，先 `/cancel`（同时清除该聊天的排队消息），再发送目标命令。

`/retry` 沿用当前绑定的 OMP 会话，由 OMP 决定可重试的回合与恢复方式。命令回执（如 `Retrying the last failed turn.`、`Nothing to retry.`）以 `OMP：` 通知独立投递，生成内容照常流式返回。若当前回合仍在运行，可先 `/interrupt`，再发送 `/retry`；执行时以 OMP 会话当时的状态为准。

`/btw` 需要已有绑定的 OMP 会话。忙时直接使用该聊天的活 worker；空闲时精确打开原 session，回答后停止受管 worker。一次只运行一个旁路问题，主任务先完成仍会等已启动的旁路结束再释放会话。回答只使用原生权威终态，完整文本沿既有规则分段；不进入主任务输出、主 session 消息历史或 pending ask。`/cancel`、`/interrupt` 和服务停止会中止旁路；在途旁路不跨服务重启自动重放。

`/commit` 必须已有明确的聊天目录绑定。shared、多仓库或多 worktree 工作区不支持；separate 的每个单项目子区以及正常单项目 linked worktree 可以使用。判断依据是持久工作区归属，而非背景说明或源仓库的 linked worktree 总数。命令不接受额外提交参数，不推送；停止或服务中断不回滚已发生的 Git 修改。已发出的提交在重启后不自动再次执行，结果不确定时先核对 Git 状态再决定是否发起新提交。

提交策略使用安装版 OMP 的默认行为：有 staged changes 时提交暂存内容，否则自动 stage 当前仓库的改动；可能更新 changelog 或拆成多个 commit。channel 根据原生 CLI 退出码及运行前后的 Git HEAD 反馈结果；非零退出或停止时若已经产生提交，会保留并报告该提交。停止可能留下暂存改动或 Git lock，需按 Git 的实际状态处理。

提交实际开始后显示“正在提交”卡，执行中更新同一卡。卡片仅展示已核实的原生阶段及最近少量步骤，静默执行期间刷新耗时，不展示完整日志、diff、模型思考或百分比。卡片不可用或投递失败不影响原生命令与最终文本回执。无法确认进程组退出时明确显示结果未知，保留工作树保护；重启不会重放已派发的提交。

终态卡同时展示已生成的 commit message（标题及正文，合计最多 800 字符）和本次提交中 `CHANGELOG.md` 的新增内容（合计最多 1,200 字符）。两者从实际 Git 提交读取、保留换行并脱敏，超过上限标注“已截断”；无新提交时不展示这两个区块。代码 diff 和未提交的 changelog 不进入卡片。

### 独立代码审查 `/review`

`/review [重点]` 根据当前工作区的变更进行审查；省略重点时，审查各项目相对各自 HEAD 的已暂存、未暂存和未跟踪变更。shared 工作区覆盖其记录的全部项目，其他工作区只审查当前绑定的项目。可在重点中补充关注方向；每次审查结果独立，不会自动带入前一次结果，如需复核先前发现，请在重点中说明。

审查使用独立 OMP 会话，进度和结果与主任务分开，不会进入主任务输出或改动主会话、绑定。工作区可能在审查期间继续变化；结果以已采集并核实的路径、HEAD 和变更范围为准，并说明变化或无法确认、未覆盖的部分，不把未核实内容说成已审查。

审查指令要求只读，不自动修改文件或执行 stage、commit、merge、push、部署；这只是给审查助手的行为提示，不是沙箱。OMP 仍按宿主现有授权使用工具，因此不要把 `/review` 当作权限隔离或安全边界。

群或子区的新任务执行时，服务直接读取当前聊天的成员信息；运行中追加 steering 时重新读取。10 人及以下提供名称和 UID，更多成员时提供人数和查询入口。快照随对应用户输入保存：首次一次，之后只在语义变化时追加；名单顺序变化不算变动。已进入历史的快照保持原位置，未消费的 steering 不提前生效。成员读取失败时新任务不启动、steering 不并入，已有任务继续。原生 `/retry` 和重启续接保留历史，不重新读取成员或重放原始输入。

大群通过规范化名单指纹识别人数不变的换人或改名，仍不内联完整名单。原生 slash 命令的完整正文保持不变。

助手可以在普通回复中使用结构化 mention 点名成员，完整的 mention 和后续正文在同一条消息中流式更新；代码示例和普通 `@名字` 文本不会自动点名。正文超过单条消息长度限制时按既有规则分段。

安装并配置 `octo-cli` 后，助手可按当前 Bot 的权限使用 Loop、Docs、Drive、HTML、消息、文件、邮件和 Marketplace 等能力；它会通过 CLI 的 `skills`、`schema` 和帮助按需发现具体操作。

聊天身份、mention、Memory 维护和 CLI 发现指引固定放在 system；普通回合、工具续调、原生 retry 与重启续接使用相同位置和内容，CLI 真实就绪状态变化除外。worker 内非绑定的 task/eval session 不自动获得聊天专属上下文。

GROUP.md / THREAD.md（包括固定 Memory 区段）在新 session 和 compact 边界读取当前聊天最新内容。普通回合沿用已加载说明，`/move` 和重启不触发新 session 刷新。需要及时查看更新时，助手可调用现有 `description-read`；工具结果追加到对话，写前读取凭据规则保持不变。`description-write` 持久写入与会话刷新分开，compact 读取失败会取消压缩并保留已有记忆。详见[当前事实与上下文稳定性规格](docs/specs/2026-11-04-group-thread-current-facts-design.md)。

当前会话的手动 `/compact remote` 和自动压缩会在聊天中通知开始及原生确认的结果；压缩取消、跳过或失败时不会显示完成。通知只针对该聊天绑定的会话，投递使用既有消息队列。

### Loop workspace 与任务子区

owner 在已开通主群执行 `/bind loop <选择器>`。UUID 直接验证；名称或裸 slug 通过当前 Bot 的授权 workspace 列表完整分页精确匹配，多个 workspace 匹配时拒绝歧义；支持与当前 API 部署同源的 `/fleet/<workspace-slug>/issues/<identifier>` 和 `/fleet/<workspace-slug>/projects/<project-id>` 链接。回执显示实际 workspace ID 和绑定群。重复绑定同一 workspace 保留关联并检查当前变化，显式绑定其他 workspace 切换该群的感知范围。

绑定 workspace 仍按全部任务分页读取并推进快照；agent 输入只包含已有当前任务—子区关联的 task，或 `assignee_type=member` 且非空 `assignee_octo_uid` 等于当前持久化 channel owner UID / Bot UID 的 task。这里比较 Octo UID，不能将 Fleet `assignee_id` UUID 当成 Octo UID。首次 baseline 与增量使用同一门槛；其他人指派及未分配且无路由的 task 只更新快照，不启动或 steering agent。已关联 task 即使改派也继续直达原子区。owner 的人工交办和显式 `thread-bind` 沿原路径；agent 可为收到的任务复用子区、更新关联或建区派发。`octo_management create-thread` 可携带 `task_id`，`thread-bind` 显式调整关联，`thread-dispatch` 携带同一 `task_id` 校验来源；`thread-info` 和 `list-threads` 显示关联。任务描述有界预览，截断时按提示读取完整详情。

服务默认每 60 秒只扫描已绑定 workspace。已有子区的任务变化直接交给子区 agent；主群通过原有 `listen=off|merge|task` 或子区主动通知获知工作进展。澄清由 agent 选择在主群或子区进行，Loop 输入保持独立于待回答的 ask。

这是一项 Bot 授权范围内的 REST 状态感知能力；分配、状态、评论等 Loop 写回需要独立授权。扫描失败保持上次成功基线，未知创建或接受结果保留核对状态。轮询可漏掉两次读取之间已撤回的中间变化，不提供逐事件不丢承诺。详细契约与隔离验收见 [Loop 任务感知规格](docs/specs/2026-11-04-loop-workspace-task-awareness-design.md)。

### 会话分叉

`/fork [子区名称]` 与独立 `fork` 宿主工具（仅可选 `name`）只从当前聊天的精确持久绑定分叉。主群创建所属子区，子区创建同父群的同级子区。源回合运行中也立即使用受管理的 OMP `--fork` 进程读取已落盘历史；准备进程退出确认后才发布新绑定，新子区等待实际新消息再 `--resume`。未落盘的首轮、失效绑定或未知进程结果明确失败，不自动创建空会话。

新旧 session 独立推进，文件共用同一目录，不新建 Git worktree。新子区不复制源工作区归属、模型显式覆盖、待答问题、队列、goal 续跑授权或上下文注入回执。模型按新子区自身显式设置、父群子区默认、OMP 自行决定的顺序解析。已知部分结果保留；远端创建结果不明时不再次创建。

fork 目标保留原生分叉历史及显式业务正文；发送给模型时排除来源聊天自动注入的说明和成员后缀，加载目标聊天自己的说明与成员快照。

`/tan <用户请求>` 在沿用目录的 fork 子区执行请求：子区显示进度、提问和结果，源聊天收到派发回执。默认 `listen=merge`；可在子区设为 `task` 以按既有策略回传终态。目标任务在子区用 `/cancel` 取消；准备期间源聊天 `/cancel` 同时取消该聊天当前任务及分叉准备。该命令由 channel 实现，独立 session 共用文件，任何文件修改对双方可见。详细契约见 `docs/specs/2026-11-04-tan-fork-task-design.md`。

持久标记的沿用目录 fork 子区执行 `/thread merge`、`/thread remove [--force]` 时只归档 Octo，保留聊天、共用目录、Git 分支以及源/目标 session 文件。merge 等待本聊天较早工作，remove 忙时拒绝；均不等待同目录的其他聊天。回执、正文和进度卡排空后归档，新授权入站会取消排定；不发布 Git 合并成功通知。详细契约见 `docs/specs/2026-11-03-thread-fork-design.md`。

### 多项目子区

助手通过 `octo_management` 的 `create-thread` 统一创建子区、准备 worktree、绑定 cwd，并写入 Octo `THREAD.md` 背景说明。多项目由助手显式选择 layout：

- `shared`：一个子区、一个非仓库入口目录，入口下每个项目各有独立 Git worktree。适合需要同一回合联动修改的项目。
- `separate`：一次调用按项目创建多个子区，各自绑定来源仓库的隔离 worktree。适合可以独立派发的工作。

参数示例（路径替换为本机真实仓库）：

```json
{
  "action": "create-thread",
  "name": "登录链路联调",
  "worktree_name": "login-flow",
  "layout": "shared",
  "projects": [
    {"name": "web", "repo": "/workspace/web", "base": "main"},
    {"name": "api", "repo": "/workspace/api", "base": "main"}
  ],
  "background": "联调登录链路，涉及前端与 API。"
}
```

同一参数改为 `"layout": "separate"`，返回 `threads` 列表，每项携带 `short_id`、`cwd`、项目路径与分支。单项目可省略 layout；无 projects 的 `name` + `worktree_name` 单仓库调用仍可用，但 `worktree_name` 现在对所有创建必填。

所有 `create-thread` 创建（含无 projects 单仓、显式 projects 与带 Loop `task_id`）都必须提供 `worktree_name`，由助手根据任务选择简短完整的 ASCII 语义名（如 `fix-login-flow`），小写、单连字符分词，最多 100 字符；超长明确报错并要求缩短完整语义，不截断单词。shared 入口采用任务名，入口内项目目录各用独立项目 slug（如 `backend/`、`frontend/`），不同仓库的分支均为完整任务名；交换 projects 顺序不改变名称。single/separate 保持 `<repo>.<任务名>` 目录布局。实际资源占用才使用 `-2`、`-3` 递增后缀；项目显示名或规范化 slug 冲突时，须提供 `admin-web`、`customer-web` 等明确限定名。已有资源及归属保持原名。


只有结果 `ready: true` 才能继续 `thread-dispatch`；全部 worktree、持久绑定与共享说明均须成功。部分失败会返回已完成/未确认资源与错误，保留现场，不自动开始实施。THREAD.md 仅含创建目的、项目及实际路径；具体目标、实施要求与验收写在派发正文中。

shared 的记忆作用域来自主群当前持久目录：Git 仓库按主检出目录名，非 Git 目录按自身名称。主群与子区的 Hindsight 配置一致时，同名作用域可复用项目记忆。主群绑定或 Git 元数据不可确认时会在创建前拒绝；可先用主群 `/status` 查看目录，恢复原目录或在该目录执行只读 Git 检查。`/new <目录>` 会创建新会话，改变绑定也可能改变记忆作用域。

使用独立 Git 目录的仓库，其主检出与 linked worktree 的 OMP 作用域可能不同；shared 以主群绑定的实际作用域为准。

远端创建结果未知时，持久创建意图会阻止同组尚无绑定的新子区自动执行，已有绑定不受影响；owner 可显式 `/new <目录>` 建立确定绑定。shared 要求状态目录和入口祖先位于 Git worktree 之外，否则创建前即拒绝，避免把用户仓库误当入口。

shared 不支持 `/thread merge` 或工具 `thread-merge`。`thread-delete` 按持久资源归属清理，默认保留脏工作树和占用中的资源；`force: true` 才丢弃未提交改动。显式 `/new <目录>` 或 `/move <目录>` 改变当前绑定，但保留原工作区归属以便删除时清理；`/new` 无目录沿用工作区。

`/thread remove` 支持 single、separate 和 shared。它不执行合并、不启动模型任务；按持久归属处理原工作区，换绑后的用户目录不受影响。默认要求干净且 Git 确认分支已并入来源默认分支，成功时删除 worktree 和关联分支；`--force` 可丢弃未提交文件及未合并分支，唯一提交可能失去引用。来源/分支不符或本次操作结果未确认的资源保留；缺失 worktree 仍核对残留分支。项目和分支全部清理后，普通及强制命令都会删除持久记录的 shared 入口及其中剩余内容；入口之外的任务目录只在为空时删除。部分失败保留逐项结果和残留路径，不归档；全部清理确认、回执每个分段与正文/终态卡排空后才归档。

### 持续目标 `/goal`

需要支持 goal RPC 和 `session_settled` 的 OMP，已按 18.15.0 验证。owner 的 `set` / `resume` 授权当前会话持续执行；channel 只对目标执行 worker 加载 `src/omp/goal-rpc.yml`，开启 RPC 续跑，不修改全局设置。OMP 的 `goal.enabled: false` 仍会拒绝启动。

```text
/goal set --budget 120000 完成导入器实现并运行验收
/goal show
/goal pause
/goal resume
/goal drop
```

目标状态与单次任务结束分开：多轮续跑共用原任务，原生静止后才收尾。无进展时暂停未完成目标；达到预算时显示 `budget-limited`，不是宣布目标达成。预算按原生累计 input、cacheWrite、output，排除 cacheRead，不是硬 token 上限。已有目标时 `set` 明确拒绝；预算修改/清除需等待原生 RPC 提供相应能力，当前命令不会删除重建目标。

普通任务正忙时，目标启动/恢复请求排队；`show` / `pause` / `drop` 直接控制本聊天的活会话。暂停或删除不强行中止当前回合，需要立即中断用 `/interrupt`，取消并清队列用 `/cancel`。显式停止与 ask 超时撤销目标续跑授权，普通消息和迟到答案不会恢复目标。

服务重启会自动续接仍有授权的在途目标：先确认旧进程退出，再核对原会话和原生 goal ID，使用原生 `/retry` / goal resume；接受状态不明时停止恢复，不重新发送目标正文。详细边界见[持续目标设计](docs/specs/2026-11-02-goal-command-design.md)。

### 原生 `/autoresearch`

在已绑定的项目目录中使用：

| 输入 | OMP 行为 |
| --- | --- |
| `/autoresearch` | 开启研究模式；已开启时再次发送则关闭。 |
| `/autoresearch <目标>` | 开启或恢复研究，并把目标交给助手执行。 |
| `/autoresearch off` | 关闭研究模式；运行中的任务会先结束，再执行这条排队命令。 |
| `/autoresearch clear --keep-tree` | 关闭并清空研究状态，跳过 Git 重置；仍删除 `autoresearch.sh` 等遗留研究产物。 |
| `/autoresearch clear` | 关闭并清空研究状态；在 `autoresearch/*` 分支上默认硬重置到基线并清理未跟踪文件。没有基线时通知跳过重置。 |

**`clear` 会删除研究产物，并可能丢弃工作树改动。** OMP v18.2.6 的 `clear`（包括 `--keep-tree`）会删除 `autoresearch.sh` 及旧版研究文件；`clear --reset-tree` 还会在其他分支强制执行 Git 重置。channel 不增加确认或撤销机制。

开启、关闭和错误通知通过持久出站队列发到原聊天，带 `OMP：`、`OMP 警告：` 或 `OMP 错误：` 标签；它们与助手正文分开，不记入任务结果。研究续回合的正文和工具进度沿用现有流式消息与进度卡。

本地命令不调用模型，群说明保持待注入，直到下一次真实模型回合取得注入回执。OMP 会话中的研究模式随同一会话恢复；已用原生 OMP 验证开启后停止 worker、恢复会话再切换关闭。服务重启仍不会自动重跑已开始的任务。

研究状态、实验工具和 Git 操作由 OMP 管理。OMP 的 TUI 仪表盘不通过 RPC 提供，Octo 中查看通知、助手正文和工具进度。

channel 另补两块只读呈现，均由权威实验状态驱动，不从工具参数或文本猜测实验结果：

- **研究附卡**：进度卡常显目标、指标、基线、最佳、改善幅度和轮次进度；最近最多 6 条记录可独立展开。空间不足时减少近期记录条数并注明省略数，保留摘要；任务结束后显示终态，纯文本回退同样携带研究摘要与最近行。steer 滚出的新卡沿用同一最新快照，新的普通任务不受影响。
- **完整记录**：跨全部段的脱敏 Markdown（上限 1 MiB，超限时保留最新整行并标注省略条数；旧格式缺少轮次号的记录显示为未编号）按 bot+聊天私有落盘并原子替换。owner 随时可用 [`/autoresearch-history`](#聊天命令) 把它作为文件收回本聊天——运行中的任务不打断、不排队，重复投递只发一次，没有研究记录的聊天只回一句提示，成员与其它聊天都取不到它。
- **投递韧性**：导出的附件在入队时即固定字节，之后的报告重写不改变已待发内容；报告落盘失败只记日志，不影响产生它的任务；服务重启后仍可导出上一份记录。

有待回答问题时，聊天中的普通回复优先作为答案，而不是新任务。可点击问答卡片，也可直接回复文本；同一轮多个问题可用一条文本一起回答。默认等待 6 小时后停止等待中的回合，问题仍可回答，之后的答案会唤醒原会话继续处理。

## 配置与数据

| 项目 | 默认值或说明 |
| --- | --- |
| 配置文件 | `~/.oco/config/config.json`；使用 `--config` 指定其他文件。 |
| `botTokenEnv` | 默认 `OCTO_BOT_TOKEN`；自定义名称须以 `OCTO_` 或 `OMP_CHANNEL_OCTO_` 开头。 |
| `allowedGroupIds` | 默认空数组；与运行中开通并持久保存的聊天取并集。 |
| `ompCommand` | 默认 `omp`；也可用启动参数 `--omp-command` 指定可执行文件。 |
| `stateDir` | 默认 `~/.oco/state`；保存 `channel.sqlite`、附件、研究完整记录报告及运行状态。省略时首次 `start`/`run` 自动迁移旧标准目录；显式配置仍生效且不迁移。 |
| `sessionsDir` | `~/.oco/sessions`；按项目目录隔离保存 OMP 会话。 |
| 服务日志 | `~/.oco/logs/channel-YYYY-MM-DD.log`，保留 14 天。 |
| `groupHistory` | 默认启用，每轮最多注入 50 条群/子区历史。 |
| `attachments` | 默认启用，附件大小上限 25 MiB；启动时清理超过 14 天的附件。 |
| `ask.timeoutMs` | 默认 6 小时，可配置为 30 分钟到 7 天的整数毫秒。 |
| `OMP_CHANNEL_OCTO_ZED_MODE` | 默认关闭；按 channel 配置 Zed 本地或 SSH 链接，详见[配置与协议边界](docs/specs/2026-11-11-local-file-link-resolvers-design.md)。 |
| `decisions` | 默认关闭；显式配置协议、HTTPS API 根地址、模型及独立密钥环境变量后，启用子区 PR/MR 引用判断。 |

状态、会话、附件和日志可能包含私有内容，应按敏感数据保存和备份。配置字段及校验以 [src/runtime/config.ts](src/runtime/config.ts) 为准。

### 状态目录与自动迁移

省略 `stateDir` 时使用 `~/.oco/state`；显式配置仍生效，且不会触发自动迁移。省略 `stateDir` 的服务首次 `start`/`run` 时，会在打开目标数据库和注册 Bot 之前，自动把旧标准目录 `~/.local/state/omp-channel-octo` 的 SQLite 状态迁到新目录，保留已提交的 WAL 数据、owner、绑定、任务、队列、outbox 及其他已有记录。目标已存在且无法证明属于同一次迁移时拒绝启动，不会覆盖或合并，也不以空数据库冒充迁移成功；迁移中断后可安全重试，无法确认旧服务已退出时同样拒绝启动。

迁移不改写现有持久路径：已有 OMP 会话及其 session ID、Git worktree、工作区目录与绑定、数据库中记录的附件绝对路径均保持原位置、原身份和原内容；旧状态目录中的既有附件、spool、上下文 sidecar 和其他文件不会被删除、移动或失效，新文件写入 `~/.oco/state`。`oco check` 与 `oco launchd install` 不创建、不迁移状态目录，迁移只发生在服务启动路径。

### 只读 HTTP 状态接口

状态接口默认启用；服务进程有独立 Bearer token 时监听 `0.0.0.0:8765`，缺少 token 时 channel 继续运行并提示接口未启动。在服务目录的私有 `.envrc` 设置：

```sh
export OMP_CHANNEL_OCTO_HTTP_TOKEN='<32 字节随机值的十六进制编码>'
# 可选：覆盖默认监听地址和端口
export OMP_CHANNEL_OCTO_HTTP_LISTEN_ADDRESS='0.0.0.0'
export OMP_CHANNEL_OCTO_HTTP_PORT='8765'
```

监听地址必须是 IP 地址；`0.0.0.0` 会监听所有 IPv4 接口，请按需限制主机防火墙。设置 `OMP_CHANNEL_OCTO_HTTP_ENABLED=false` 可关闭接口。环境变量优先于原有 `statusHttp` 配置；`OMP_CHANNEL_OCTO_HTTP_TOKEN_FILE` 或原有 `statusHttp.tokenFile` 可作为未设置环境变量 token 时的回退，该文件必须由运行服务的当前用户拥有、权限为 `0600` 且无额外 ACL。文件 token 每次请求重新读取；环境变量 token 更改需要重启进程。不要将 token 写入仓库或聊天。

客户端使用普通 HTTP(S) base URL；服务不区分 Tailscale、局域网或公网，网络可达性由系统网络、DNS 和监听/防火墙配置决定，只需相应填写 URL，例如 `http://my-mini:8765`。Bearer token 不加密传输；公网访问必须使用 HTTPS（例如经 HTTPS 反向代理），否则明文 HTTP 上的 token 可被窃听。客户端配置位置和状态面板行为见 [OctoBuddy Enhancer 说明](packages/octobuddy-enhancer/README.md)。

接口提供只读的服务和聊天状态，以及当前聊天的命令提示目录；不接受任务、消息或重启操作。它独立于聊天中的 `/status` 命令。命令目录按聊天绑定的工作目录读取 OMP 可用命令，空闲聊天会启动并关闭一个隔离探测 worker；该查询不会向模型发送消息。

### 外部决策与 PR/MR 引用

将以下块合并进私有配置，并在服务启动环境中提供 `OMP_CHANNEL_OCTO_DECISION_KEY`；不要把密钥写入仓库或聊天：

```json
{
  "decisions": {
    "enabled": true,
    "protocol": "openai-decisions",
    "baseUrl": "https://api.openai.com",
    "model": "gpt-6-luna",
    "apiKeyEnv": "OMP_CHANNEL_OCTO_DECISION_KEY"
  }
}
```

Typesafe 使用 `protocol: "typesafe-systemone"`、`baseUrl: "https://api.typesafe.ai"` 和对应账号可用的模型 ID。`baseUrl` 是 API 根地址，可含代理前缀，不附加 `/v1/decisions` 或 `/v1/systemone`；两种协议分别转换请求，不是仅换地址的同一套 wire format。密钥变量必须以 `OMP_CHANNEL_OCTO_` 开头，由宿主读取，并从 OMP worker 与父进程死亡 watchdog 的环境中剥离，不复用 OMP 账号。

启用意味着允许指定 provider 处理当前子区受理的有限可见正文、简短说明和候选链接。引用文字保留中性来源标记，助手正文只使用最终可见文本；不会加入成员 UID、工具原始结果、文件、附件内容或其他聊天数据。URL 和凭据模式会先净化再限长，但这不是完整的敏感信息识别服务，operator 仍须确认 provider 的数据政策。

只有被高概率判断为本任务产出、修复、评审或跟进对象的链接才绑定；参考或信息不足不绑定。后台判断不阻塞聊天，失败不重试、不通知；已确认引用跨重启保存，未完成判断不恢复、不补扫历史。宿主 `thread-info` 返回 `references: {"mr": [], "pr": []}`，各数组保存规范 URL；这是 channel 本地元数据，不是 Octo/Fleet 远端字段。关闭决策服务后仍可读取已有引用。

Typesafe SDK 0.7.0 在 Bun 的原响应流锁定路径使用随 `bun install` 应用的固定版本补丁；保留 `patches/`、`patchedDependencies` 和锁文件。详见 [引用绑定规格与验收](docs/specs/2026-11-04-thread-pr-mr-reference-binding-design.md)。

### 多来源 watch

用户明确要求持续关注时，agent 可调用 `watch` 的 `discover` 查看可用来源和限制，再创建 GitHub PR 或 GitLab MR 订阅。GitLab 资源使用 `gitlab://<host>/<namespace>/<project>/-/merge_requests/<iid>`，访问沿用该 host 的 `glab` 身份；GitHub 使用 `gh` 身份。相关事件可在原任务授权范围内触发独立排队续办。

订阅默认 6 小时、最长 24 小时，不自动续期；来源请求、Decisions 请求和续办分别有预算。结束条件可使用 `endWhen: {"field":"merged","equals":true}` 等确定性等值规则，支持 `state`、`merged`、`title` 和 `headSha`，与自然语言 `endCondition` 互斥。自然语言判断会发送必要的有界来源内容到配置的 Decisions 服务，须为每个订阅明确授权；仅确定性规则无需外传。`/watch list`、`/watch <id>` 和 `/watch stop <id|all>` 可由 owner 管理当前聊天的订阅。

首批只观察 PR/MR 状态快照与指定评论、review 或 notes，不承诺行内讨论、CI 或完整事件历史。多页扫描尽力而为：会报告检测到的覆盖缺口，但扫描间删除、覆盖或迟到的事件可能遗漏。详细授权、去重和恢复合同见 [多来源 watch 规格](docs/specs/2026-11-17-multi-source-watch-subscriptions-design.md)。


## 日常运维

```sh
oco status
oco logs --tail 200
oco logs -f
oco restart
```

当前守护进程自动识别实现支持 Super；无需在 channel 配置中填写程序名。未识别到守护进程或匹配到多个候选时，CLI 会拒绝猜测。日志读取使用服务自己的日志目录。

服务就绪后会向已绑定 owner 的私聊发送「omp-channel-octo 已启动」，正常停机前发送「omp-channel-octo 正在停止；在途任务将挂起，启动后继续。」，两条通知均附本地时间、时区偏移和服务 PID。Super、`oco` 与聊天命令触发的正常启停使用同一路径；正常重启依次收到停机和启动通知，聊天命令原有回执保留。

每条生命周期通知只尝试一次，最多等待 2 秒；失败记服务日志，不阻止启停，不在下次启动补发。通知直接发送，不受任务出站队列阻塞；尚未绑定 owner 时跳过，首次认领不补发启动通知。SIGKILL、崩溃、断电和启动失败不保证停机或失败通知；断线重连不重复发送启动通知。

### macOS launchd

也可生成 launchd 配置并显式加载：

```sh
oco launchd install --config ~/.oco/config/config.json
launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/com.omp.channel-octo.plist"
```

安装命令只写 plist，不启动服务，也不创建或迁移状态目录；状态目录在 plist 托管的实例首次 `start` 时准备。使用环境凭据时，生成的 plist 会包含 token，必须保持私有权限；安装前先确保当前环境已提供凭据。launchd 托管实例的启停使用 `launchctl`，当前 `oco restart` 的自动识别路径面向 Super。

卸载时先停止，再删除 plist：

```sh
launchctl bootout "gui/$(id -u)/com.omp.channel-octo"
oco launchd uninstall
```

## 开发与验证

```sh
bun run typecheck
bun test
```

测试覆盖权限、持久化、流式投递、重启恢复、工作区和 RPC 生命周期；HTTP/WebSocket 与真实子进程夹具不调用模型。默认 transport 夹具的 Bot ID 按测试进程隔离；显式 Bot ID 仍用于同身份互斥与恢复验证。

CLI 协议测试通过 `tests/fixtures/cli-process.ts` 隔离 HOME 与宿主的 `OMP_CHANNEL_OCTO_HTTP_*` 配置，默认关闭 HTTP 状态接口；专门的 HTTP 测试显式启用自己的 loopback 端口与凭据。等待 CLI 连接或业务回复时检查进程是否提前退出，并附退出码及捕获的 stdout/stderr；并发读取 CLI 数据库的轮询使用有界 SQLite 锁等待。

排查失败时可运行 `bun test --bail=1 --no-orphans`，在首个失败后退出并清理测试子进程。Bun 的单测超时不限制整套测试总时长；外部执行器应分别设置整体运行期限。

上下文、目标与 BTW 另有显式真实 OMP 验收，使用隔离的配置/会话、有限 localhost 模型替身和本地 Octo fixture，不需要模型凭据，也不连接常驻 Bot：

```sh
bun tests/benchmarks/goal.ts
# 或 OMP_REAL_COMMAND=/绝对路径/omp bun tests/benchmarks/goal.ts
bun tests/benchmarks/btw.ts
bun tests/benchmarks/context.ts
bun tests/benchmarks/restart.ts
```

可选的 AOT 发布构建会先检查 `bun build --help` 是否明确列出实验性 `--aot`；旧版 Bun 会在写入产物前拒绝构建：

```sh
bun run build:aot
```

请将 `dist/oco`、`dist/oco-agent-runtime`、`dist/oco-watchdog`、`dist/tests/preview-card.acceptance.test.ts` 和 `dist/runtime/omp/` 一起部署；preview test、OMP 扩展、goal 与 ratchet RPC 配置都是可读的外部资源。常规 `bun run` / `bun link` 仍运行源码。AOT 的 `status` / `restart` 按编译程序路径识别 Super，不依赖二进制目录作为工作目录；`test --card` 使用打包测试资源并调用 Bun test。离线回归会用假 Bun 校验参数，不发送真实消息；另验证 watchdog、扩展加载和正常消息路径，不连接真实 Bot 或模型：

```sh
bun tests/benchmarks/aot.ts
```

`context.ts` 捕获实际 provider 请求，比较固定 system 与消息前缀，验证成员输入归属、retry/恢复、compact fresh read、主动 reread 及 task/eval 隔离。它证明接线和上下文内容，不测量真实 provider cache 命中率；失败时保留并输出临时诊断目录，成功后清理。

涉及执行卡片布局的改动还需运行真实预览，并在 Octo 客户端检查：

```sh
oco test --card        # 发送真实预览卡
```

该命令会先读取 `.envrc` 再运行打包或源码验收测试，并使用其中配置的 Bot 凭据、API 地址和预览目标发送真实消息。源码 CLI 读取 checkout 根目录的 `.envrc`；AOT 默认读取二进制目录的上一级 `.envrc`（仓库默认 `dist/oco` 因而读取仓库根目录），也可用 `OMP_CHANNEL_OCTO_ENV_FILE` 指定独立部署时的 env 文件。该命令是线上验收操作，不是离线单元测试；CLI 不会主动打印已加载的凭据。

### 代码结构

仓库是单一 private Bun package（`package.json` 无 `workspaces`，无拆包），运行时代码全在 `src/` 下，按领域目录组织：

```text
src/cli.ts                  CLI 与服务生命周期
src/service.ts              权限、命令、调度和任务协调
src/contracts.ts            传输、入站、worker、服务与命令契约
src/host-tools.ts           worker 暴露的宿主工具及其绑定目标
src/questions.ts            持久化问答与答案交付
src/outbox.ts               正文分块、串行编辑与有界重试投递
src/display-name.ts         uid → 显示名解析（问答归属）
src/typing-lease.ts         每聊天 typing 租约与续期
src/bot-events.ts           Bot 事件队列长轮询（卡片点击）
src/target.ts               聊天与流目标键
src/errors.ts               共享错误面与瞬时失败判定
src/abort.ts                取消信号转失败路径
src/octo/                   Octo HTTP、WebSocket、消息及卡片传输
src/omp/                    OMP 子进程、RPC、事件与进程清理
src/store/                  SQLite 持久化与迁移（index.ts 门面 + store-*.ts 分域读写）
src/cards/                  执行进度跟踪、卡片渲染与交互问答卡片
src/session/                会话身份、目录布局与回合上下文
src/inbound/                入站权限、正文组装、附件与群历史
src/commands/               命令解析、模型切换、持续目标与 /thread 指令
src/tasks/                  任务串行链、会话租约与失败分类
src/threads/                子区目标解析、归档与完成通知
src/workspace/              工作目录解析、隔离工作区与 Worktrunk 适配
src/runtime/                配置、守护进程识别、日志、launchd 与重启
src/research/               研究呈现与报告导出
tests/                      行为测试、协议和子进程夹具
```

详细契约见 [总体设计](docs/specs/2026-09-12-octo-channel-design.md)，专题设计见 [docs/specs/](docs/specs/)。
