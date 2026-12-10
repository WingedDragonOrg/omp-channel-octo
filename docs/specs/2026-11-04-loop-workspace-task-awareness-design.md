# Loop workspace 任务感知与子区路由

日期：2026-11-04
状态：已实现并通过客观预过滤及隔离验收；未部署

## 2026-12-07 Loop 输入唤醒判断

原始需求：“排查并解决 Loop 事件通知频繁唤醒群聊 agent、造成群消息堆积的问题；回答当前是否已有 decision 模型在唤醒前判断必要性。”补充：“应该全部 decision 模型去判断，而不是根据什么固定字段之类的”。用户选择判断服务不可用时直接唤醒，并授权以下字段外传。

用户要求减少 Loop 只读系统输入造成的群聊排队和无意义回复，并明确：所有符合资格的 Loop 输入均由 Decisions 判断是否需要唤醒，不按变化字段直接放行或过滤；Decisions 未配置、失败或无法判断时沿原路径唤醒。用户授权将任务标题、截断描述、状态、负责人类型、计划日期及变化前后值发送给当前配置的 Decisions 服务，不发送聊天记录或凭据。

在既有身份、关联、权限和路由门槛之后、agent 任务接受之前，分别对 baseline、created 和 updated 输入进行语义判断。仅明确且高置信地判定无需处理时不唤醒，并持久记录该结果；不确定、服务错误或未配置时交付。快照始终推进；同一输入的业务变化一并判断，不能只按某个字段过滤。待接受的旧输入遵守相同规则，已经接受或接受结果不明的输入维持原有恢复语义。判断期间如绑定、路由或资格发生变化，重新核对后才能接受或跳过。判断结果不授予 Loop 写权限。

验收使用隔离 Decisions 和本地任务夹具：普通日期变化被判为无需处理时不生成 agent 任务或群消息；需要处理的输入按现有路由可靠交付；无配置、失败和不确定时交付；重复扫描和重启不重复受理已判断输入。判断不可用时日期变化也会唤醒，这是避免漏处理的明确取舍。现有 `in_review` 单独变化的客观快照过滤继续适用。

本节替代下文要求所有合格业务变化均直接进入 agent 的描述；身份和路由门槛不变。

## 2026-11-12 路由更新

审查中状态变化及已结束子区的 Loop 路由以 `2026-11-12-loop-event-thread-wakeups-design.md` 为准：单独转入 `in_review` 只推进快照；其他同时发生的合格业务变化仍交付。已归档或成功收尾子区的关联保留，后续合格事件由主群 agent 处理，人工消息重新激活子区不恢复自动子区路由。本节替代下文中与此相冲突的状态变化和归档后路由描述。

## 用户原始需求（2026-11-10）

1. “未知 Loop allocation 状态不应影响或阻碍任何操作……不只限于无关子区或 thread-send-parent。”排查子区对话、其他操作、创建及恢复路径，同一创建任务也须覆盖；以远端实际结果为准，处理可能已创建的资源，不虚报成功。
2. 同一任务未知创建后允许再次发起创建；owner 已确认可能产生重复子区。保留未知记录，报告风险及新请求的实际结果，不自动删除子区。

## 未知创建的非阻塞设计

Loop 创建结果未知时，保存每次尝试及其已知远端身份，历史不确定性不作为聊天、回传、创建或恢复的门禁。相同在途操作继续共享结果；已结束但结果未知的尝试允许新的实际创建，即使 native 调用身份相同也不得将未知视作成功。新尝试获得独立身份和持久预留，历史尝试跨重启保留；已知路由继续复用，版本 CAS 继续防止旧尝试覆盖新关联。创建回执区分远端确认结果和历史未知结果，提示可能存在重复子区；不猜测未知子区身份或自动删除资源。已确认的实际工作区、会话和授权约束仍由其各自契约处理。旧版工作区创建意图没有 Loop 来源字段，无法从无远端 ID 的意图区分 Loop 创建和普通创建；此类无身份意图均不再作为聊天和回传门禁，已知工作区仍按其真实持久归属检查。

验收覆盖未知及重启恢复时的子区对话、`thread-send-parent`、同一任务的新创建、不同任务创建、并发和重复调用、远端再次失败及成功、已知部分结果和绑定版本变化；只使用隔离资源。原规格中“未知远端分配不自动重试创建”及相应验收由本节替代。

验证：定向 Loop、子区与 fork 回归 164 项通过；已知远端 ID 的未知记录在后续创建预留后仍不阻挡派发。`bun run typecheck` 通过；Loop benchmark 两次重启后重复输入为 0，离线 restart benchmark 的 graceful/SIGKILL 两场景均无会话重叠或重复副作用，fork benchmark 通过。验收使用隔离进程和临时资源，未操作常驻服务或真实 Loop 写接口。

## 2026-12-08 不完整创建的核实与处置

### 用户原始需求

1. “处理截图中的子区创建残留问题……先核实当前实际状态和代码，定位原因；设计并实施经确认的安全修复，使未来可处理此类不完整创建。”保留持久历史与不确定结果语义，不直接修改运行中数据库，不推测资源归属；删除 worktree 或远端资源前须核实并取得具体授权。
2. “旧的应该支持 agent 进行一键清理”；“问题是需要明确原因，且 agent 可以自主将待核实修正，或者移除待核实状态的资源，而不是卡死在那里。”
3. 用户同意：尽可能自动核实真实结果，确实无法证明时保留待核实，不能将不确定结果强行报告为成功或失败。跨群反馈需求暂不处理。

### 处置契约

Agent 可针对当前群当前 workspace 的 Loop task 核实未完成创建：读取持久创建、实际子区删除结果及工作区候选，报告具体阶段、可获得的失败原因、候选路径、仓库、分支与检查证据。新增创建在启动受管进程之前持久化启动意图，并使用受控启动协议，在允许进程产生副作用前持久化精确进程组身份；同时持久记录实际退出或结果不明。明确已失败的操作保留实际原因；不能把所有异常替换成同一句同步未知。原始原因缺失的旧记录如实说明，不能从当前状态编造历史原因。

核实和执行使用同一任务身份及创建尝试身份，复核当前 workspace/route 版本和候选快照；并发中的创建共享原操作。确认原进程组退出必须依赖持久受管身份或其他可验证的独立退出证据；旧记录没有子进程身份时不得补造，不能仅凭调用 worker 已退出、目录存在或没有匹配的进程名推断原进程组退出。核验候选路径、Git 注册、来源仓库、分支和路径身份；缺失检查同时核对 Git 注册和残留分支。进程退出或资源身份无法确认时不能清理。只根据有效证据修正状态，不以候选路径存在或相同 HEAD 推断原同步成功。已确认远端删除的持久清理记录可证明该子区删除，但不能证明本地资源已经移除。

Agent 可生成精确处置清单；宿主验证批准人为有权处置资源的 owner，并将其批准持久绑定到父群、任务、创建尝试、逐项资源身份、操作及清单摘要，不能信任模型转述或裸确认标志。首次外部副作用前，基于尝试身份、绑定/路由版本与候选快照原子取得持久处置租约；创建、改绑与恢复识别租约，处置到已知安全终态后才释放。执行前重验路径、Git 仓库、分支、工作区状态及已批准范围，变化则拒绝原计划。默认不丢弃未提交改动，不自行删除未授权分支、未知文件或未知资源。清理及修正逐项保留结果和持久历史；失败或中断不能虚报成功或盲目重放。确认旧远端和本地相关资源已处置后，以创建尝试身份和绑定/路由版本原子退役旧 `allocated` 记录，使后续显式创建可进行；不能覆盖期间新绑定或自动派发任务。

### 验收

使用隔离数据库、远端夹具及临时 Git 仓库覆盖：原因保留；候选存在、缺失、身份不匹配、未提交修改、进程运行/退出/不可确认；远端删除成功与查询失败；用户批准的精确清理范围；部分失败、重启、重复请求、并发创建及绑定变化。只读核查真实旧记录；不操作真实资源、Loop 业务状态或常驻服务。

## 背景与目标

由 owner 将 Loop workspace 显式绑定到 Octo 主群。channel 使用当前 Bot 合法获准的 REST API 对绑定 workspace 做全量分页快照，但 agent 输入仅包括已有当前 task—子区路由的任务，或 `assignee_type=member` 且非空 `assignee_octo_uid` 匹配当前持久化 channel owner UID / Bot UID 的任务。owner 从持久 channel store 读取；比较 `assignee_octo_uid`，不把 Fleet UUID 型 `assignee_id` 当作 Octo UID。首次 baseline 与增量使用相同门槛；其他人指派或未分配、且无路由的任务只推进快照，不启动或 steering agent。已有路由的任务即使改派仍直达原子区。owner 人工交办和显式 `thread-bind` 保持原有路径；输入资格由宿主的身份与路由字段匹配确定。

自动开工范围排除 `backlog`（待规划）、`done`（已完成）和 `cancelled`（已取消）。全量只读快照仍保留这些状态；任务变化不按新状态过滤，已有路由的变化送原子区，未关联且负责人符合条件的变化送主群，由对应 agent 结合上下文处理。人工明确交办和显式关联不受自动开工门槛限制。自动创建子区和派发前复核任务最新状态；已接受工作不因状态变化自动取消。

本规格只定义 channel 自身能力。Fleet 源码及服务不作修改；不注册 daemon/runtime、不 claim Loop execution、不实现其执行协议。Loop 评论、状态、分配及其他业务写回不因绑定或收到任务数据而获得授权，仍需单独授权。

## 关键决策

| 项目 | 决策 |
| --- | --- |
| 入口 | owner-only 内建命令 `/bind loop <url\|workspace_id\|workspace_name\|workspace_slug>` |
| 扫描范围 | 仅扫描持久绑定的 workspace ID；名称和 slug 的发现仅发生在绑定解析时 |
| 初次绑定 | 提交覆盖 workspace 全部任务的首次快照；仅对状态允许开工且符合路由/成员指派门槛的任务交付 baseline |
| 自动动作 | 符合自动开工门槛的任务可复用或新建子区并派发；状态变化交由对应 agent 处理 |
| 澄清 | agent 自行决定在主群或对应子区与人澄清 |
| 路由 | 当前 task 路由直达对应子区；无路由但由 owner/Bot 成员指派的任务变化交给主群；其余无路由 task 只更新快照 |
| 主群获知进展 | 沿用子区创建时的 `listen` 策略，或子区主动通知；不逐条转发已关联任务的 Loop 变化 |
| 感知方式 | 默认每 60 秒分页扫描并比较任务快照；同一绑定不重叠，不同 workspace 的扫描和待交付输入独立推进 |
| 可靠性 | 持久保存基线、变化、关联及创建意图；状态轮询不是完整事件日志 |

60 秒是工程默认值，不增加本次范围之外的轮询配置面。正常感知延迟约为一个间隔加扫描、排队耗时；故障和服务停机期间没有固定时限保证。

## 已验证的接入事实

以下区分现有事实与待实现设计，不能将本节只读验证当作 channel 集成验收。

- 当前安装 `octo-cli schema task.list`：`GET /fleet/api/v1/tasks`，必须提供 `X-Workspace-ID`；使用一基 `page`、`page_size`，返回 `total/page/page_size`，响应契约页大小最大 100。
- 列表支持 `date_field=created_at|updated_at` 与 `date_start/date_end` 同时使用，起点包含、终点不包含；没有已确认的 `updated_since` 或事件回放 cursor 契约。本设计先采用完整分页快照，不把时间筛选等同于可靠增量事件流。
- `task.get` 为 `GET /fleet/api/v1/tasks/{task_id}`；`workspace.get` 为 `GET /fleet/api/v1/workspaces/{workspace_id}`，均使用显式 workspace 范围。workspace 名称和 slug 可通过有权限的分页 `workspace.list` 解析。
- 已以当前 Bot `28azkybli6q43216d14_bot` 完成只读实测：workspace 列表成功；一个授权 workspace 的任务第 1、2 页返回不同任务，总数为 11；任务详情和 `updated_at` 时间范围查询成功。该次样本记录了 `task_id`、`assignee_type/id`、`created_at/updated_at`，未验证新增字段的线上取值。Fleet `internal/handler/issue.go:61` 将可空 `AssigneeOctoUID` 输出为非省略的 `assignee_octo_uid`；`internal/publicapi/normalize.go:55–69` 保留该字段，`:234–247` 仅转换 agent/squad 类型、保留 member。Fleet `docs/member-assignee-octo-uid.md:5–16,38` 明确 member 的 `assignee_id` 是 Fleet user UUID、`assignee_octo_uid` 是 Octo UID；channel 只用后者匹配 owner/Bot。
- Fleet `internal/middleware/workspace.go:758–790` 校验 Bot、Space/workspace 范围并进行 Project 授权；`owner_fallback.go:12–35` 仅接受服务端验证的 owner 授权来源。channel 不选择他人身份或绕过权限。
- Loop 客户端 `packages/dmloop/src/issueDeepLink.ts:26–72` 定义 `/fleet/<workspace-slug>/issues/<identifier>` 与 `/fleet/<workspace-slug>/projects/<project-id>` 两种含 workspace 的链接；普通 `/loop` 不携带 workspace 身份。
- channel `src/service.ts` 的 `hostToolHost().deliverToChat` 直接走追加或独立任务接受；`src/threads/thread-notify.ts` 已定义系统通知不是问题答案或新增授权。新输入复用这些边界，不走普通文本回答 ask 的入口。

既有验证覆盖 Bot 的只读字段样本、本地 HTTP 分页与错误边界，以及旧版隔离的 Loop→主群/子区、迁移和重启路径；本次新增公开字段由 Fleet API 源码与契约文档证明，未声称有新的线上值实测。实际服务器的跨页一致性与大 workspace 持续轮询负载仍需按部署规模观察；本规格不把局部读权限或本地验收等同于这些线上保证。现有用户 WebSocket 广播及 status webhook 不作为本设计依赖，也不要求 Fleet 增补能力。

## 命令与绑定

### `/bind loop <selector>`

命令只允许 owner 在已开通的主群执行；私聊及子区返回适用范围说明，不创建绑定或 agent 任务。绑定归属为当前 Bot 与主群，群聊绑定不是 Loop 服务端授权。

解析剩余全文作为一个 selector，支持名称中的空格：

1. UUID：直接读取同一 ID 的 workspace，校验实际访问权限。
2. URL：只解析与当前 Octo API 部署同源的已知 Loop 深链接路径，从上述任务/项目链接提取 workspace slug，经完整授权列表唯一解析到 ID，再读取 workspace 验证。链接用于提取 workspace，不绑定链接中的单个任务或 Loop project；不请求任意 URL，不从无 workspace 身份的 `/loop` 推测当前选择。
3. 名称或裸 slug：分页读取当前 Bot 可访问的全部 workspace，同时按完整名称及 slug 精确匹配，以不同 workspace ID 去重；零匹配报未找到，多个 ID（包括名称与另一 workspace 的 slug 冲突）报歧义并列出候选 ID。列表未完整读取不得宣布唯一或提交绑定。

列表记录以 `workspace_id` 为身份，详情以 `id` 为身份；兼容既有详情 `workspace_id` 形状。若记录同时包含两个身份字段，均须为有效 UUID 且一致；详情身份还须与请求 ID 一致。只接受服务端返回的 workspace ID，不从 slug 推导 UUID。当前 Octo Server Project 派生 workspace 使用该 Project UUID；Loop 业务项目的 `project_id` 是独立身份。

确认 ID 指解析、验证并在成功回执展示最终 ID，不增加第二次交互确认。成功回执包含主群、workspace 名称和 ID；持久化以 ID 为准，名称变更不改变目标。

每个主群有一个当前 workspace 绑定。重复绑定同一 ID 保留原关联并执行一次状态扫描，不重复进行初次整理；显式绑定不同 ID 替换该群当前绑定，递增绑定版本。旧 workspace 的在途扫描结果不能提交到新版本，旧待交付输入不再新增派发；已接受的 agent 工作不自动取消。旧任务关联按原 workspace 保存，不串到新 workspace。重新绑定已有历史的 ID 时使用其持久关联进行整理。

绑定解析或首次完整任务读取失败时，不发布成功绑定、不启动初次整理，已有有效绑定保持原状。名称列表只在上述解析需要时使用；日常扫描、启动恢复和 ID 绑定不要求枚举 workspace。

#### REST 响应解析

工作区详情的 HTTP JSON 是直接的 workspace 对象，使用 `id` 校验请求的 UUID；工作区列表仍使用分页对象中的 `data` 数组和 `workspace_id`。任务列表使用分页对象，任务详情使用 `data` 对象。CLI 的输出封装不属于服务端响应。解析、完整分页或必要任务详情校验失败时，不提交候选绑定、快照或 baseline。以隔离 HTTP 服务和临时 SQLite 覆盖名称、slug、UUID、身份不匹配及失败保持原状态。

2026-11-05 使用当前 Bot 对授权 workspace 只读核对：workspace detail 为直接对象；列表行含 `workspace_id`；task detail 的原始内容含 `data` 对象，任务列表返回分页元数据，样本三页合计 245 条。CLI 会将列表和分页元数据归一化到自己的输出封装。隔离 HTTP/SQLite 集成覆盖分页、任务详情补读、绑定与失败时的旧状态保持。

不同主群的显式绑定独立。相同 workspace 被绑定到不同群时，快照读取可共享，自动处理和任务关联仍以各自群的授权范围为准；不跨群推断或复用子区。

### 初次整理输入

首次完整扫描将绑定版本及覆盖 workspace 全部 task 的快照在本地事务中发布。状态允许开工且已有路由的 task 直达对应子区；没有路由的 task 还须满足 owner/Bot 成员指派条件才进入主群 baseline。无符合条件的 task 时不创建或交付空 baseline agent 输入。owner 仍通过原命令路径收到绑定回执；不能将原 `/bind` 文本当作模型 slash 命令再次执行。

Baseline 摘要携带 workspace 身份、task ID、符合门槛的任务摘要、已有 task—子区关联、允许的自动动作及来源说明。每批最多 20 个摘要，标明本批稳定身份、数量和 task IDs；标题/描述分别预览最多前 160/600 个 UTF-16 代码单元，超限附省略号与截断标记，并提示按 workspace/task ID 读取完整详情。存储为全部 workspace task 保留完整快照；不符合 agent 交付门槛的任务不进入 baseline 或 agent prompt。基线提交后观察到的变化另行持久化并按完全相同的路由/指派门槛处理。

Agent 结合任务状态和变化上下文处理输入；待规划、已完成和已取消的任务不自动开工。

## Loop task 与子区关联

### 身份与工具

“Loop task ID”与 channel 自己的执行 task ID 分开命名。完整路由键为 `(bot_uid, parent_group_id, workspace_id, loop_task_id)`，一个路由键只有一个当前子区目标。一个子区可以承载多个显式关联的 Loop task，改绑某个 task 不影响其他关联。

`octo_management` 扩展如下：

- `create-thread`：可选 `task_id`，但 `worktree_name` 始终必填，带 `task_id` 时同样不能省略，缺少时在远端分配前拒绝。从调用所在主群或子区的真实父群解析当前 workspace；验证 task 属于该 workspace 后，为该 task 预留创建意图，准备子区，ready 时发布关联。创建与绑定完成后，agent 再用 `thread-dispatch` 派发正文。
- 新增 `thread-bind`：必填 `task_id`，按既有 `short_id` 规则定位本群子区；设置或显式替换该 task 的当前关联。重复绑定到同一目标幂等。回执包含 workspace ID、task ID、原目标及新目标；替换不删除原子区或取消其已接受工作。
- `thread-dispatch`：可选 `task_id`，用于标注任务来源。携带时必须与该目标的当前关联一致；派发本身不隐式改绑。workspace/task 来源随实际子区输入持久保存，当前路由在实际接受前复核。同一 channel 任务的同一 native `toolCallId` 使用稳定输入身份，已确认接受不重复执行，steer 结果不明时保留 pending claim 并拒绝降级为第二个任务。普通派发省略时维持原行为。
- `thread-info`、`list-threads`：返回本地已知的关联 workspace/task IDs；保留既有分页/截断说明，不通过名称或 THREAD.md 猜关联。

带 `task_id` 的工具只能操作本群当前绑定 workspace 及本群子区，不接受模型提供其他 workspace 或 owner 身份来扩大范围。已关联 task 再次请求 `create-thread` 时返回既有目标；需要换目标时使用显式改绑，不能自动再建一个。

`task_id` 单值对应一个当前路由目标；`create-thread` 携带它时不得一次产生多个 separate 子区，相关参数在外部副作用前拒绝。多项目可创建一个 shared 子区；需要 separate 子区时先按既有方式创建，再由 agent 显式选择其中一个作该 task 的路由目标。

### 创建与改绑顺序

创建预留在远端创建前持久化；所有 `create-thread` 子区（创建均带 `worktree_name` 隔离工作区）都覆盖，带 `task_id` 的创建同样必须提供 `worktree_name`。已有 ready 目标及已知部分结果按实际身份处理；未知远端分配保留历史，同时允许同一任务的新尝试。并发在途调用共享当前尝试，已结束未知尝试的重试可能创建重复子区，回执报告这一风险。

当前仓库的 Octo 创建请求仅发送名称；列表按群读取，详情要求已知 short ID，均未提供按原请求身份查找结果的契约。创建回执丢失时保留未知，不能根据名称或时间认领子区。要恢复同一子区并继续准备，需要上游提供可重复使用的创建幂等键，或按原请求身份精确查询结果的接口；这一结论基于仓库内传输实现与离线夹具，未验证线上服务。

创建预留记录其依据的 workspace 绑定版本和 task 关联版本。`thread-bind` 显式修改关联会递增版本；创建 ready 发布及重启恢复必须以原版本条件提交。期间已发生改绑或 workspace 替换时，原创建不得覆盖当前关联：保留实际分配结果及资源归属供核对，回执分别报告已创建资源和当前有效路由目标，不报告原目标绑定成功，也不自动派发或删除已创建资源。

只有远端子区、所需工作区、绑定及说明准备成功才发布可路由关联；ready 与关联发布保持原子可见。THREAD.md 继续只记录简短背景和实际路径，任务正文及验收放入派发内容。

改绑与实际输入接受之间复核关联版本：尚未接受的变化送当前有效路由；旧目标已确认接受的输入不再复制给新目标，也不自动取消。没有当前路由的变化只有在 `assignee_type=member` 且非空 `assignee_octo_uid` 匹配持久 channel owner UID 或 Bot UID 时才进入主群，主群按本聊天顺序处理；其他变化只推进快照。创建完成前的待交付变化在接受前重新选择目标。

## 扫描、变化与交付

### 快照比较

- 只读已绑定 ID，默认每 60 秒完整分页扫描，页大小 100，使用服务端已有的 `created_at asc` 排序。一次扫描内按 task ID 去重；分页结束后才可提交。
- 快照比较涵盖任务创建与列表/详情可读的业务变化：标题、描述、状态、优先级、`assignee_type`、Fleet UUID 型 `assignee_id`、`assignee_octo_uid`、Loop project、父任务及计划日期。比较规范化业务字段；`updated_at` 是来源版本信息，不因它单独改变就重复唤醒 agent。涉及详情的字段由实际读契约补读，不能凭空假设列表完整。
- 评论、执行日志、运行时心跳及每次中间修改不属于本次感知范围。assignment 变化（包括取消分配）仍推进 workspace 全量快照。已有路由的变化送原子区，不受新 assignee 影响；无路由时负责人符合条件的变化送主群，不按状态过滤。
- 初次 baseline 和新出现的任务应用自动开工状态门槛；已有任务的业务变化按路由和负责人条件交付。
- 扫描中任何一页或必要详情读取失败，丢弃本轮候选，不改变成功基线，不生成本轮部分变化。下一轮仍比较最后成功快照。
- 同一有效绑定连续三次扫描失败时，向有权主群发送一次有界提示，说明扫描失败及上次完整快照仍保留；出站行保存 workspace ID 与 binding version，并在每次真实 transport dispatch（包括退避重试、重启恢复，以及 await 送达状态未知提示后）复核 Bot/`getOwnerId(botUid)?.trim()` 非空、目标权限和当前绑定仍与该快照一致。绑定变化或目标失权时将旧提示标为 dead、不发送；完整扫描成功并提交后重置故障提示状态。旧版无 guard 的 Loop 告警没有保留授权来源版本，无法无歧义地区分过期告警和普通 outbox 行，因此不按 ID/文案猜测迁移；这类历史行仍沿用旧队列语义，不受本次撤权/重绑定门禁保障。
- 发送前暂时读不到授权或绑定时，该条通知保持未发送，按原身份作有界复核，不推迟同聊天的独立消息。明确失权或失去原绑定才按撤权丢弃；复核预算用尽则记录查询失败。
- 任务从列表消失不能单凭缺失认定已删除或解除关联，不自动建区、清理资源或开工；删除事件的完整跟踪不在本次范围。

成功快照及其派生变化在同一事务保存。变化记录包含路由键、递增本地版本、前后业务值、观测时间、来源版本和交付状态；稳定输入 ID 来自这条变化记录，不以 `updated_at` 或内容 hash 单独作全局唯一键，以保留跨扫描观察到的 A→B→A。

定时扫描和同 workspace 的显式绑定扫描共享当前群/workspace 的读取—提交串行段，避免较早读取的旧快照在新结果后回写。绑定 selector 解析独立进行，不同 workspace 的显式替换不等待旧 workspace 读取，旧结果仍由绑定版本及请求代次拒绝。

### 路由与恢复

实际交付前重新读取当前绑定、关联、最新成功快照中的负责人、状态及聊天权限；实际接受独立任务前再次校验：

```text
Baseline 或 Loop task 变化
  ├─ 有当前路由的后续变化 → 对应子区 agent（不看当前 assignee）
  ├─ 无路由，member 指派给 channel owner/Bot → 主群 agent
  └─ 其他无路由任务 → 仅快照，不启动 agent
```

既有子区删除、工作区未就绪或访问拒绝时，保留变化和关联，不静默改送主群当作未关联任务，也不自动新建。需要人或主群修正关联时，每个未解决故障产生一次有界处置提示；它不是逐条任务变化通知。归档子区保留关联，沿用既有消息到达后的重新激活行为。

输入携带明确的系统来源、workspace/task 身份、变化摘要和当前关联，不冒充用户命令，不回答 pending ask，不授予新增权限。Loop 输入独立持久排队，按聊天 FIFO 执行，不并入人工回合；task-aware 自动派发也独立排队，以保留状态复核和可恢复的来源身份。

独立任务使用稳定输入 ID durable 接受。未派发输入可在恢复后交付；已确认接受的工作按现有原 session 恢复。重启先恢复旧进程所有权，再处理这些输入。升级前已接受且来源不明的 steering 保持原恢复语义；稳定 ID 和持久回执保证重复扫描、重复命令及重复交付不重复接受同一变化，不承诺接受状态不明时自动 exactly-once。

取消清理只将实际接受的系统输入记为已交付。停机先封闭并中止 Loop 的新读取/交付，再按既有流程关闭 worker，最后在关闭 store 前等待 Loop drain。

尚未接受的 pending 输入在事务中重新准备：按最新快照裁剪失去关注资格的任务；主群 baseline 内已建立子区关联的任务持久拆为逐 task 子区输入，余下的 owner/Bot 任务继续以有界主群批次交付。全无关注任务时将该输入置为 `superseded`。拆分后的输入身份持久保存，重复准备不重复生成；`intent`、`unknown` 和已接受输入保持原接受语义。

### 主群与子区的信息边界

已关联 task 的正常变化只发子区，主群没有对应镜像消息、agent 任务或 steering。主群获知工作结果沿用 `docs/specs/2026-09-17-thread-completion-notify-design.md`：`listen=off|merge|task`，默认 merge；listen 不是 Loop 变更订阅。

Loop 变化直接在子区接受为独立 channel 任务时，保留系统来源，并使其执行终态按该子区现有 task 监听策略判定；成功回传携带该任务真实 assistant 结果的脱敏有界摘录，缺失时明确不可用，失败原因保持原有行为。steering 部分仍没有独立终态。合并失败及修复失败的抑制保持不变。子区主动通知主群走当前已授权消息能力，不新增越权身份或自动向 Loop 写回。

## 职责与持久化边界

- Loop 读端口独占 CLI/REST 请求、分页与响应归一化，沿用当前 Bot 的凭据和 API 路由，不注册或切换 Bot。部署未具备有效读权限时明确报错，不伪造空列表。
- workspace 感知协调器保留绑定 workspace 的全量分页快照并比较业务变化；只按当前 task 路由优先、否则按 member `assignee_octo_uid` 与持久 owner/Bot UID 精确匹配决定 agent 目标。不得按 assignee UUID、project 名单或主观任务相关性筛选；不创建子区、不自行操作 Git。
- ChannelStore 拥有群—workspace 绑定版本、快照、变化/初次整理交付台账、task—子区关联及创建预留，原子约束放在存储层。
- CoreService 负责输入路由、权限复核、聊天/session FIFO 和生命周期；agent 通过宿主 thread 工具维护关联并执行工作，不让扫描器直接调用模型或操作 Git。
- 旧数据库迁移为上述能力增加存储；没有 workspace 绑定的既有聊天行为保持不变，不能从上下文文字推导绑定。跨进程恢复沿用现有 worker、创建意图和 workspace 所有权规则。

## 真实保证与成本

状态查询不提供完整事件日志，分页也没有已验证的跨页一致快照保证。查询间发生后又撤回的创建/分配或业务变化可能不可见；页间并发变动可能造成当轮跳项，后续扫描用于再次核对持续存在的状态，不承诺每次中间变化不丢。要逐事件保证需要不同的上游读取契约，当前设计不作此承诺。

每个独立 workspace 全量扫描约需 `max(1, ceil(N/100))` 次列表读取，必要详情另外计费；1,000 个任务按分钟扫描约 600 次列表请求/小时。不同群绑定同一 workspace 时可共享读取，但保留独立授权与路由。扫描本身不调用模型；仅对首次 baseline 或后续变更中符合“已有 task 路由，或 owner/Bot 当前 member 指派”条件的输入启动 agent。实际限流、列表字段覆盖和大任务量耗时需在实施验收中测量，不以样本权限推定所有 workspace 可读。

## 验收标准

1. owner 可用 UUID、已支持的 Loop 深链接或完整名称绑定主群；名称唯一解析覆盖全部分页，重名/无匹配/中途失败有明确结果且不改已有绑定。无 workspace 身份的 URL 不猜测目标，外部 URL 不触发任意地址请求。
2. 成功回执显示实际 workspace ID 和目标群；首次快照覆盖 workspace 全部任务，但 baseline 仅交付符合“当前路由或 owner/Bot 成员指派”门槛的 task；零符合任务不启动空 baseline agent。重复命令、重启及同 ID 重绑不重复整理；替换绑定时旧扫描不能提交，新旧 workspace 关联不串用。
3. 日常扫描、启动恢复及 UUID 绑定不调用 workspace list；未绑定 workspace 无任务扫描。第一页成功而后续页失败时，成功基线和派生变化均保持不变。
4. 首次 baseline 和增量严格按相同规则筛选 agent 输入：已有当前 task 路由，或无路由且 `assignee_type=member`、非空 `assignee_octo_uid` 匹配持久 channel owner UID / Bot UID。符合条件的 owner/Bot task 可沿原工具路径更新关联、创建子区并派发；其他无路由任务不自动交给 agent。Fleet UUID 型 `assignee_id` 不与 Octo UID 比较；人工交办和显式 `thread-bind` 不受自动筛选限制。
5. task 创建、assignment 变化/取消分配及所列业务字段（包括 `assignee_octo_uid`）可被全 workspace 快照比较识别；纯更新时间变化不触发。跨扫描 A→B→A 是两个变化；未观测中间态不伪造事件。非合格任务变化推进快照但不产生 agent 副作用。
6. 有当前路由的 baseline/增量变化仅到对应子区，且不因 assignee 改派中断；无路由时仅当前 owner/Bot member assignment 的 task 到主群，其他人指派和未分配 task 只推进快照。改绑后未接受变化仅到新目标，已接受输入不复制；不同群、不同 workspace 的同名任务不串线。owner 人工交办和显式 `thread-bind` 沿原路径。
7. 同一 task 的并发创建共享当前尝试，当前路由最多一个；远端创建前后、ready 前后和绑定发布前后的崩溃覆盖普通及 worktree 子区。创建期间显式改绑或替换 workspace 时，旧创建及其恢复不能覆盖新关联，回执区分已分配资源与当前目标。未知远端分配保留历史且允许新尝试，报告可能存在重复子区；多目标 separate 参数在副作用前拒绝。
8. pending ask 保持原答案所有权，Loop 输入不作为答案、不当作 slash 命令、不扩大权限。符合门槛的 agent input 可按原语义澄清；只更新快照的 task 不产生模型请求、channel 执行任务、子区创建、steering 或通知。
9. 子区缺失/未就绪/无权限不隐式解除关联或重复建区，未解决故障只产生一次处置提示。归档可按现有消息语义重新激活；不因列表缺项自动删除资源。
10. 既有 listen 默认与合并失败抑制保持；task 档覆盖直接接受的 Loop 独立任务终态，steering 无独立终态。每次 Loop 变化不会因订阅而自动镜像到主群。
11. 数据库迁移在抛弃式只读一致性副本上用真实应用迁移演练并二次打开，既有数据保持；隔离进程/协议夹具验证扫描→路由门槛→主群/子区交付、故障恢复和接受状态不明路径。Loop CLI benchmark 保留真实 60 秒 timer、原生单次建区和两次 restart；证明其他成员/未分配 task 的初次与增量输入被抑制且快照推进、prompt 不含这些 task IDs、对应无 agent 副作用，已关联 task 改派后仍直达 child。运行定向回归、typecheck、全量测试及既有 restart benchmark。
12. 验收不修改 Fleet、不注册常驻 Bot、不调用真实写接口、不创建真实 Loop 任务或子区、不重启常驻服务。真实 Bot 读权限验证仅作明确授权范围内的只读检查；模型及 Octo 写入行为使用隔离本地夹具。
13. `backlog`、`done`、`cancelled` 的任务不自动开工；已有任务的状态变化按路由和负责人条件交付对应 agent。对尚未接受的开工输入重检最新状态，自动建区和派发前读取实时状态；显式人工交办继续可用。

## 交付边界

实现与文档保存在当前任务工作区，未提交、推送、合并或部署；常驻服务、生产数据库结构、Loop 业务状态及本子区 THREAD.md 保持原运行状态。实际环境只做当前 Bot 身份和授权任务字段的只读检查，所有 Bot 注册、线程创建、模型请求及重启验收均发生在独立本地夹具。

## 实施与验收记录

2026-11-04，Bun 1.4.4；安装版 OMP、真实 channel CLI/RPC、有限 localhost 模型及本地协议夹具：

- `bun run typecheck` 通过；最终 `bun test` 为 **1418 pass / 0 fail**，104 个文件、8678 条断言。
- 定向 Loop API/store/core 回归 **78 pass / 0 fail**。覆盖 owner/Bot 与其他成员、未分配、Fleet UUID/Octo UID 区分、类型和 UID 碰撞、转入/转出、明确路由、空 baseline、全量快照、pending 裁剪及事务拆分、接受状态保护、交付前改派/改绑和 ask 隔离。
- `bun tests/benchmarks/loop.ts` 通过：真实定时扫描先将两项不关注任务的新业务值写入快照，模型请求、执行任务、建区和消息副作用均未增加；随后第二次定时扫描将已关联任务改派给其他成员的变化直达原子区。两次重启后仍无重复输入或主群镜像。最终为 **6 次模型请求、10 次 Loop 读取、1 次建区、1 个主群任务、3 个子区任务**，不关注任务 2 项，其 agent 副作用为 **0**；重复输入、主群变更镜像及 workspace list 请求为 **0**。有限模型检查无关 task ID 及独有标题/描述不会进入 agent prompt。
- `bun tests/benchmarks/restart.ts` 的 graceful/SIGKILL 两场景均通过；恢复在途任务 2 个、恢复排队任务 2 个，中断通知、会话重叠与重复副作用均为 0。
- 同一组 SQLite DDL 已通过真实状态库的只读一致性副本演练：`ChannelStore.open` 应用迁移并二次打开，原 **27 张表、12,223 行**的全部原列逐表摘要保持一致，新增 5 张 Loop 表，`integrity_check=ok`。私有副本已删除，生产数据库未经应用迁移。负责人 UID 存于任务 JSON，本次过滤修正未增加 DDL；回归同时验证旧 JSON 缺该字段与 `null` 等价。
- 当前 Bot 的授权只读任务样本已验证此前的 14 个公开字段；新增 `assignee_octo_uid` 已核对现有 Fleet 响应与 public API 保留契约，并通过本地真实 HTTP list/get、详情补读及非法类型回归，尚未实测其线上取值。线上跨页一致性、大 workspace 负载仍属于运行观察边界。

| 验收项 | 当前证据 |
| --- | --- |
| 1 | `tests/loop-api.test.ts` 的分页名称/URL/UUID、重名、错误响应；`tests/core-loop-command.test.ts` 的命令作用域与无模型误启动。 |
| 2 | `tests/store-loop.test.ts` 与 `tests/core-loop-prefilter.test.ts` 的有界 baseline、零关注任务、子区分路、同 ID 幂等和版本替换；真实 CLI baseline 建区派发。 |
| 3 | API 分页失败与不完整响应回归；routing 的读取失败/替换竞态；真实 CLI 读取审计无 workspace list。 |
| 4 | API 的 canonical Octo UID；store/core-prefilter 的严格身份及路由谓词；`tests/core-loop-tools.test.ts` 的显式绑定、改绑、人工操作与来源校验。 |
| 5 | store 的时间戳不触发、业务差异、身份解析变化、转入/转出、缺失保留及已观察 A→B→A；真实 CLI 的忽略任务新业务值快照。 |
| 6 | core-prefilter 的既有路由 baseline、改派后子区直达、接受前重检与跨范围隔离；真实 CLI 的原子区回执及主群任务计数。 |
| 7 | store/tools 的普通与 worktree 创建、唯一预留、并发/重放、未知及部分远端结果、ready CAS 和多 separate 拒绝。 |
| 8 | core-prefilter 的不关注事件零输入与 pending ask 保持；routing 的系统来源、队列和完整数据；真实模型请求边界的任务泄漏检查。 |
| 9 | routing 的关联子区不可用、故障提示去重与恢复；子区操作和回传的未知分配非阻塞回归及原有归档行为。 |
| 10 | routing 的直接 Loop 独立任务 listen 回传；既有 thread-notify 与合并抑制测试；真实 CLI 的主群镜像为 0。 |
| 11 | 最终定向/全量/类型检查、两次实际周期扫描的 CLI benchmark、restart benchmark、真实数据库副本迁移及旧 pending/JSON 回归。 |
| 12 | 写路径与 Bot/模型协议验收全部使用 localhost 和抛弃式资源；真实环境仅作授权身份/字段只读检查及数据库 backup。 |
