# Agent 运行时与 Channel 分离设计

日期：2026-11-20  
状态：版本切换代码已实现；聚焦隔离回归通过，完整实机验收尚未执行。

## 用户原始需求

1. 实现 agent 运行时与 channel 服务分离：channel 重启期间正在运行的 OMP 进程继续执行；重启后接管同一进程和任务。借鉴 Orca 后台 daemon 持有进程、客户端重新连接的思路。
2. 先调研 worker、stdio RPC、host tools、进程看门狗、任务与输出恢复，形成 SDD 并实施。运行时独立持有 OMP 进程和通信，重连后恢复任务、事件和交互；保留机器重启或运行时退出后的持久会话恢复能力。
3. channel 重启不得终止仍受运行时管理的 OMP；不得重复执行 prompt 或并发写同一会话。处理重启期间输出、任务完成、host tool 调用及 ask，消息和状态不丢失、不重复。验证进程身份和归属；未知时不能误判退出并启动第二个 worker。保持权限、取消、队列和投递语义，不操作生产 resident bot。
4. 使用隔离环境真实运行 OMP，在执行中重启 channel，证明同一 OMP PID 持续运行、任务完成且结果正确投递；覆盖重启期间输出、host tool/ask、重复重连、取消、worker 或运行时退出、未知归属和 session 独占，以及冷恢复和生命周期回归。
5. 补充并替代第 3、4 项中有关远端消息补送与不重复的要求：“不要视图改任何服务端的东西，我们保证自己就行，我们没有任何补送和不重复的需求”。prompt 不重复执行和 session 独占要求保持不变。
6. 用户要求修复恢复故障：「不应该有结果未知，报错就是报错，正常就是正常……丢失了直接 kill……为啥要阻塞任务？」
7. 用户补充：「新会话，但不代表不 resume，这是两件事」；要求先定位并回收旧进程，确认退出后用新运行进程 resume 原会话，继续队列，避免已确认退出的旧记录阻塞。
8. 用户要求升级 runtime 时「新的使用新 runtime，旧的使用旧的 runtime，都结束了释放旧 runtime」，并确认普通 agent turn 结束即可释放其旧 worker；后续 turn 仍 resume 原 session。新旧版本并行时同一 session 不得并发写入，已运行任务不得中断。

## 已核实的基线

- `src/omp/index.ts` 在 channel 进程内持有 OMP 的 stdio、RPC 请求表、活动 prompt、事件回调及 host-tool 闭包；匿名 pipe 不能由新 channel 根据 PID 重新打开。
- `src/omp/process.ts` 的 watchdog 监视 channel 身份；channel 消失后终止 OMP 进程组。`src/runtime/worker-lease.ts` 和 `src/service.ts` 的正常停机也关闭 worker；启动恢复先回收旧 worker，再将已接受任务通过新 worker 和原 session 续接。
- `src/outbox.ts` 和 store 持久化已进入 channel 的文本流与投递状态，不保存 channel 未读取的 OMP 事件。`src/questions.ts` 用 toolCallId 认领持久问题，但一般 host tool 的远端副作用没有统一的幂等记录。`octo_send_file` 当前生成随机投递身份；题卡发送和本地回执之间也存在未知结果窗口。
- 现有 `tests/benchmarks/restart.ts` 是冷恢复测试，明确要求旧 worker 退出；它不能证明原 PID 跨 channel 重启存活。现有冷恢复的 `/retry` 也不承诺工具副作用恰好一次。

## 目标边界

运行时进程独立拥有活动 OMP 进程、stdio、RPC 状态和 watchdog。channel 只拥有受权消息、业务编排及 Octo 投递；正常关闭或崩溃不关闭活动运行时任务。正常取消仍指向原 worker。机器或运行时退出后，确认旧进程组退出才进入现有同 session 冷恢复；身份或退出状态不明时保持阻塞。

IPC 仅限本机当前用户，受私有状态目录权限及每次运行身份约束；不新增网络监听或开放通用 agent 服务。同一 Bot 可同时存在当前版本和排空中的旧版本运行时，每个运行域单独持久标识、互斥和身份校验。启动、重连、停止和运行时死亡之间必须有持久身份记录与明确的互斥仲裁；不能凭 PID 存在性、过期 socket 或连接失败认定旧进程已退出。watchdog 监视实际运行时；运行时自身异常退出时沿用可确认的进程组回收。

## 协议与所有权

每个活动运行以稳定的 bot、task、session、worker ledger ID 和运行时代次标识。创建意图必须在实际 spawn 前持久化；spawn、PID/PGID/进程身份、watchdog 就绪和 session 绑定在可恢复记录中有明确阶段。未知 spawn 结果不能重试创建。运行时持有唯一 session 执行权；channel 重启接管相同 task 和运行而非重新派发 prompt。单一 channel 连接通过代次栅栏取得控制权；旧连接失效后不得继续提交结果或控制操作。重复重连只重建代理，不创建新的 OMP 或新的任务。

每个运行域使用独立 SQLite 锁库的 `BEGIN EXCLUSIVE` 长事务仲裁；锁文件存在与否不代表锁归属。运行时在私有目录保存进程身份、随机握手凭据与 worker 台账，通过 Unix socket 和版本化协议接收 channel 连接。新连接接管时递增对应运行域内的连接代次并关闭旧连接，旧连接不得继续发控制请求。channel 的 worker ledger 保存 runtime ID，启动时逐域重新连接和核对；旧行保留 legacy 归属，避免把未知 runtime worker 当作旧式本地进程回收。

运行时协议 v3 区分目标冷恢复的输出身份；v4 增加按 task ID 持久封口。取消时 v4 先封口，等待该任务已进入的创建请求收敛，再停止并确认全部运行；封口跨运行时重启保留，后续对该 task ID 的创建和派发被拒绝，不影响其他任务。v1–v3 不具备此原子保证：可以停止已知运行，但不能仅凭运行列表证明没有竞争创建，取消结果保持未确认。v1 可连接并接管已有运行，但不允许创建新 worker。

runtime worker 台账记录创建意图、进程身份、会话与运行阶段：`spawn-intent → identity-verified → omp-ready → active → stopping → exited-confirmed`；已证明没有创建进程的启动失败记录为 `not-spawned`，身份不明时为 `unknown` 并保持会话占用。运行时死亡后 stdio 不能按 PID 恢复，须确认旧进程组退出，再使用原有冷恢复。

prompt 使用稳定 dispatch ID 和参数摘要；相同 dispatch ID 返回原状态，不重复向 stdin 写入。运行时内的事件序列供重连观察；channel 将 prompt 接受事件写入任务台账。运行时自身退出后，按原有接受状态和进程身份规则进行冷恢复。

运行时在 channel 断开时保留 worker 事件和终结状态，重连后交给原任务；channel 仍使用现有 outbox 和投递语义。事件、任务身份和活动状态由运行时管理；持久存储和重连方式须保证运行中的 prompt 不因重连重发。远端消息送达与重复沿用现有服务端及 outbox 行为。

RPC 请求、回复、active prompt、分块解码和 OMP 收发由运行时保留。持久化 prompt dispatch intent 与 OMP 接受事件仍是独立边界；断连不重发 prompt。scheduler 在 channel 恢复时先恢复活动任务和 exact-session 排他占用，再释放新入站和队列。控制操作有稳定身份；取消意图先落盘，再对原运行执行 abort，重复操作不得建立第二个 worker。

## 版本切换与排空

- 交付物使用不可变版本目录，包含 channel、runtime、watchdog 和相应 OMP 资产；构建和发布不得覆盖任何运行中可执行文件。完成构建并校验后原子切换当前版本，失败保持旧版本可用。
- channel 启动时依据交付物身份识别目标版本；当前域提供新 worker，仍有活动任务的旧域只接管其已有 worker，不接收新 worker。新旧任务按已持久化的 task、run 和 runtime 身份路由；重启或重复部署不得丢失旧域或误接到新域。
- 同一 chat 和 exact session 仍串行；同一 session 旧 worker 退出确认且相关输出、host tool 和问答已结算后，下一个普通 turn 在当前 runtime 中 resume 原 session。一般 turn 以最终结算为边界；持续目标需等 `session_settled`，`agent_end.willContinue=true` 不结束占用。独立聊天可立即使用新 runtime。
- 旧域先停止接受新 worker；仅当没有运行或创建中的 worker、未结算派发和待处理 host 调用，且其 worker 进程均已确认退出后，才关闭旧 runtime；确认旧 runtime 进程退出后释放该域。排空、删除与新请求创建必须原子仲裁；重复 channel 重启可恢复排空进度。关闭旧域不得误杀任何身份不明进程，不得将历史记录视作活动 worker。
- 输出结算以最终快照和稳定分段已持久进入 outbox 为准，不等待远端送达；outbox 后续独立投递。host tool 以原运行时的稳定调用身份追踪，并在 OMP 确认接受结果后才记为结算；原生 toolCallId 缺失时使用运行时已有的稳定调用 ID，不凭相同结果摘要猜测并发调用。结算凭证只存身份、状态和摘要，不复制原始参数、结果、prompt 或消息正文。
- 启动失败、旧域不可连接、身份未知和版本切换中途崩溃时，按原 task/session/runtime 精确保留归属，避免重复派发和同 session 双写；独立 session 不因另一个域的运行而被全局锁住。旧域未完成输出或恢复处理时不得报告已排空。
- 旧版单域台账原样接管为旧域；新版本首次启用和连续多次升级均可恢复。版本目录仅在无存活进程及恢复引用时清理；首次运行与源码模式有稳定版本身份，不凭协议版本替代构建身份。
- 使用跨域共享、持久的 exact-session 占用和 task 取消栅栏；创建意图及 spawn 前原子认领，只有关联运行退出确认且结算完成才按运行身份释放。未知状态保持占用。取消与创建、归属转移在同一仲裁下序列化；取消确认前封口全部已登记域、等待在途创建收敛并确认所有相关运行退出。
- 在启动域或发送创建请求前持久登记域身份、版本、台账位置和状态；恢复先枚举全部未释放域及旧单域，再核对 worker 和 channel 台账。不能依赖创建返回后才写入的 worker ledger 发现运行。
- 切换必须通过持久状态机冻结旧域创建入口，再发布唯一的新创建目标；崩溃后按状态完成或回退。旧域不可达且有残留创建意图时，先以其离线账本、原 run/session 和精确进程证据结算可确认的结果；仍未知的意图及其实际会话占用保留，不能释放原 session 或重放创建。冻结与会话占用在同一仲裁下生效后，未知旧 run 不阻止新域为无关 session 服务，也不代表旧域已排空。
- 旧版单域账本不可读且可能包含尚未导入 fleet 的写者时，当前无法确定受占用的 session；启动保持失败，不能把未识别写者当作不存在。
- 旧域进程确已退出时，保留旧 run 不可变归属和退出证据；原子登记原 task 的新 run 及当前目标域后，才允许在原 session 冷恢复。归属转移和取消、恢复重复执行按持久身份仲裁。

## Host tool 与 ask

运行时保留 host 调用及其原生 toolCallId；channel 断开不取消运行时等待。重连后重建对应 host tool 和 ask 等待，并把结果返回同一 OMP 调用。取消传递给原 worker，保留既有任务及 ask 超时语义。

跨进程崩溃时，外部服务调用与本地提交不是一个事务；执行结果未知时沿用各工具已有的恢复与未知结果语义。答案沿用 question CAS 和原 toolCallId，恢复等待中的交互。审批、权限和 bot 身份仍由现有 channel 规则决定。

运行时保存每次 OMP host 调用的原生身份、请求和等待状态。channel 恢复后重建对应 host tool 和 ask 等待，并将结果交还同一 OMP 调用；调用与答案的持久化沿用各工具现有语义。

OMP 在 channel 重连前接受取消结果时，运行时仍保留该结果确认；重连后先交付原调用的取消，再按原调用身份结算已接受的结果。


## 故障与恢复

- channel 正常退出或 SIGKILL：运行时和 OMP 不因 channel 退出被杀，输出和 host 请求继续保留；新 channel 恢复事件、交互和队列。
- 本地连接意外中断时，channel 核对原运行时进程身份并自动接回同一代 daemon；活动事件从已处理位置续接，工具调用沿用原身份。运行时身份不明或已换代时保持未知状态，不因重连重放有副作用的操作。
- worker 已确认退出：先消费已有事件和结果，再按真实终态结算；未确认业务结果不推断成功。
- OMP local-only RPC prompt (例如 `prompt_result.agentInvoked === false`) 可正常完成，但不会产生 `prompt_accepted`；不得合成 `agent_start`。若任务已终态且精确持久化的 runtime dispatch 可作为结算证据，且 worker 退出、进程身份、输出、ask、host-call 证据均完整，则即使没有 assistant result text 也可结算：已完成任务必须由 completed dispatch 支持；failed dispatch 只支持 failed/cancelled/interrupted 等相应失败或取消终态。对缺失正文使用任务与终态域分离的结果哈希，不伪造 `result_text`，以便部署重启后恢复已完成的 local-only/空输出任务。显式 dispatch refusal 仅在 runtime 明确证明没有 dispatch 记录时才能按失败结算；`settledBy=null` 还要求没有 `prompt_accepted` 且全部运行历史无派发记录。活动/unknown dispatch、无法验证进程或运行身份、未决 ask/host call 或不完整输出仍 fail-closed。
- worker 启动失败且该运行的进程已确认退出、没有任何 prompt 派发记录时，按启动失败结算并释放队列；身份或派发结果不明时仍保持阻塞，并向聊天报告进程状态无法确认及后续任务等待。OMP 启动诊断以有界字段保存在私有运行时台账中。
- 运行时已确认退出：核对 PID、进程组和启动身份；身份一致的旧进程组先终止并确认退出，再执行同 session 冷恢复。旧 PID 不存在且进程组已退出时也视为退出；不存在的旧工作目录不能单独当作进程仍存活。已接受的任务通过原 session 的原生续接恢复，不重发原 prompt；后续队列保持顺序。旧身份仍可能存在或不可验证时阻塞，不启动同 session 的新写者。
- 已终态任务的历史运行，若每个进程均已确认退出或未创建，且没有未确认的活动写者，不得仅因无派发的旧启动记录缺失 session ID 而阻塞后续任务。旧派发结果未知时，只有同一任务后续运行的已确认终态能证明结算，才解除该历史记录的阻塞。保留原始记录，不以清理历史作为恢复前提。
- 对早于 host-call 追踪的旧版终态任务，不能凭空补造调用回执。精确核对其全部历史运行已退出、派发已终结、无未决问答或提示后，允许释放 session 和排空旧域；保留原有成功、失败或取消结果，不重放历史操作。旧账本不能证明脱离旧 channel 的外部子进程或远端副作用是否结束，不得据此宣称其成功或回滚。
- 网络发送结果未知：沿用现有 outbox 及工具的投递和恢复语义。
- 同时存在多个 channel 或运行时启动者：仅身份与持久互斥均确认的实例拥有写入权；失败方不终止或接管未知进程。

## 验收

在临时 HOME、state、session、凭据和 Git 目录中，使用真实安装 OMP、有限 localhost 模型及本地 Octo fixture；不得注册或重启生产 bot。

1. 任务发出第一段输出后暂停，记录真实 OMP PID、身份、session 与 task；分别以正常关闭和 SIGKILL 替换 channel。重启期间释放模型输出并完成任务，断言同一 PID 持续存活、同一 session 无并发写者，任务完成且结果正确投递。
2. 在 channel 离线时分别触发 host tool 与 ask，重连后完成原调用；检查 toolCallId、答案和返回值。覆盖重复重连、部分输出和任务在离线期间终结。
3. 重连前后取消正在运行的任务和等待的 ask，验证原 worker 接收取消，队列顺序与既有取消/超时语义保持；重复取消不重复副作用。
4. worker 退出、运行时退出、身份不明、同一 session 并发请求和重复启动均通过真实进程与故障注入验证；身份不明不产生第二个 worker，确认死亡后的冷恢复不重放原 prompt。
5. 运行相关 worker、ask、输出、恢复、生命周期和隔离的现有 restart 基准；该冷恢复基准按新旧运行时实际故障条件更新，不以重写断言代替同 PID 热重启证明。
6. 注入已完成任务的多次历史运行，包含已退出且没有 session ID 或派发的启动尝试、旧派发结果未确认但后续运行已完成；重启后同目录的新任务能开始，历史记录保留，真实未退出进程仍不能使用原 session。
7. 使用真实本地进程组验证：原工作目录消失时仍能核对并回收旧进程；PID 已复用时不向新进程发送信号；旧进程组已消失时允许恢复。旧 worker 退出确认后，已接受任务使用原 session 续接，不重复派发原 prompt，后续队列继续。
8. 启动旧版并保持真实任务运行，切换至新版本：不同 session 新任务使用新版，同 session 后续 turn 等旧任务结算后以原 session 在新版运行；旧 PID 和任务在切换期间保持不变，旧域排空后退出。
9. 覆盖 channel 正常重启及 SIGKILL、重复和连续版本升级、持久化边界崩溃、取消、ask/host tool、输出未排空、`agent_end.willContinue=true`、持续目标、旧域不可连接与身份未知；验证各任务唯一归属、同 session 不并发写、不重发 prompt、无关 session 可运行。
10. 隔离构建两代真实产物，校验旧进程可执行文件未被覆盖、新旧资源分别匹配各自版本；验证首次升级已有单域台账、未结算旧域保留、已排空旧域释放及失败切换不破坏正在运行的版本。
11. 在跨域同 session 并发创建、域登记与 channel worker ledger 落盘之间、切换冻结/发布之间、归属转移与取消封口之间逐点注入崩溃和重试；断言旧域可发现、只有一个 session 写者、取消不遗漏在途创建且不重复执行。

## 验证记录

- `bun tests/benchmarks/agent-runtime-restart.ts`：真实 OMP、隔离 channel 和本地 fixture；验证同一 PID 跨重启、离线输出与离线完成、host tool、ask 重连及取消。
- `bun tests/benchmarks/restart.ts`：隔离运行时退出后的 graceful/crash 冷恢复、队列顺序、session 排他与副作用。
- `bun test tests/agent-runtime.test.ts`：身份未知、session 独占、worker 退出与重复 attach。
- `bun test tests/store-restart.test.ts tests/store-goal.test.ts tests/core-restart.test.ts tests/core-ask-restart.test.ts tests/omp-worker.test.ts`：215 项通过。
- `bun test tests/cli-lifecycle.test.ts tests/core-lifecycle-notices.test.ts tests/core-progress-card-recovery.test.ts`：40 项通过。
- `bun run typecheck` 通过。
- 版本切换隔离验收：真实 OMP 使用本地模型和 Octo fixture，验证 SIGTERM/SIGKILL 后原进程继续、输出与 host tool/ask 恢复、原 session 续接。两代真实 AOT 产物配合 RPC fixture，验证旧单域在途任务被新版接管、独立 session 使用新域、旧域排空，以及同 session 后续 turn 在新域续接。两项分别验证，未使用真实 provider 或生产 Bot。

运行时进程存活期间事件保存在运行时内存；运行时自身退出后通过已确认进程退出与持久 session 走冷恢复，不承诺原进程内事件跨运行时退出重放。

