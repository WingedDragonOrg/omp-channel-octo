# OctoBuddy Enhancer

macOS 上的 OctoBuddy 本地插件宿主。增强器启动已安装的 OctoBuddy，不修改其应用包；插件可以在允许的页面添加界面和交互。

## 安装与启动

打开 `OctoBuddy Enhancer.app`，也可以将它移到其他目录或加入 Dock。App 包含运行时和内置插件，无需保留源码目录或单独安装 Bun；仍需安装 OctoBuddy。安装了 OctoBuddy Preview 时默认使用 Preview，否则使用 OctoBuddy。启动前请先退出所选的 OctoBuddy。

从源码构建：

```sh
bun install
bun run scripts/build-app.ts
```

生成的 App 位于 `dist/OctoBuddy Enhancer.app`。内置插件更新后，重新构建 App，退出当前 OctoBuddy，再打开新的 App。

首次启用时会提示本地调试风险。增强器使用仅绑定本机的 CDP 随机端口；随机端口不是认证，本机其他进程仍可能读取或控制应用页面。只安装信任的本地插件：插件可访问其允许页面的内容，isolated world 不是安全沙箱。如果增强宿主停止而 OctoBuddy 仍运行，CDP 端口可能继续开放；退出该 OctoBuddy 实例可关闭端口。

## 本地插件

将可信插件放在 `~/.config/octobuddy-enhancer/plugins/<插件目录>/`。插件根目录、各插件目录和 `manifest.json` 需要由当前用户拥有且不允许其他用户访问；目录权限可设为 `0700`，manifest 可设为 `0600`。目录不存在时只加载内置插件。

插件使用 Manifest V3 的 `content_scripts` 声明本地 JS/CSS 和匹配规则。脚本在允许的 OctoBuddy 页面隔离环境中运行，可通过 `window.octoEnhancer.onDispose(callback)` 注册清理函数。在 OctoBuddy 内按 `⌘⌥⇧P` 打开或关闭插件管理界面；清理无法确认完成时会报告错误。`openZed` 是内置 Zed 插件的受限能力，不是任意本地命令接口。

## Channel 状态面板

内置 `channel-status` 插件在 OctoBuddy 通信页面右边缘中部显示状态入口，默认半透明，鼠标悬停时不透明；可拖拽位置，点击展开或收起面板。将 `{"baseUrl":"http://my-mini:8765","token":"<与服务端相同的 token>"}` 保存到 `~/.config/octobuddy-enhancer/status.json`，配置服务地址和独立 Bearer token。

状态文件需由当前用户拥有、权限为 `0600` 且无额外 ACL。进程环境变量优先于状态文件，状态变量只传递给增强器宿主。从源码启动时，也可以在增强器目录的私有 `.envrc` 配置 `OCTOBUDDY_HTTP_BASE_URL` 和 `OCTOBUDDY_HTTP_TOKEN`。base URL 不要附加 `/v1/status`；公网应使用 HTTPS，明文 HTTP 会使 Bearer token 有被窃听的风险。该 token 可读取整个 channel 的状态，以及 Agent Hub 的活动和对话内容，应妥善保管。

面板显示服务整体状态及最近成功采样时间，并读取 OctoBuddy 页面提供的当前目标，随聊天切换自动查询群、子区或 Bot 私聊状态。群与子区使用页面提供的聊天 ID；Bot 私聊的页面 ID 是 Bot UID，而服务侧私聊目标是 owner UID，面板依据服务快照将其映射到该目标。聊天状态包括执行状态、模型策略、工作目录、排队任务数和待回答问题数。服务端启用、停用及 token 文件要求见主仓库 [状态接口说明](../../README.md#只读-http-状态接口)。

Agent Hub 是同一面板中的只读视图，显示当前聊天绑定会话的 agent 树、状态、活动和完整对话；切换聊天时自动读取新目标。宽屏并排显示树与详情，窄屏可切换列表和详情。无 agent 与读取失败会分别显示，不提供控制 agent 的操作；沿用上述状态接口地址和 Bearer token。

在 Bot 私聊、已启用群聊或子区的输入框输入 `/` 可查看当前聊天的 channel 与 OMP 命令。输入命令前缀可筛选，方向键选择，Tab、Enter 或鼠标补全，Esc 关闭；补全不会发送消息。未启用的群聊和子区不展示命令提示。目录包括项目文件命令和 skill 命令；由于 OMP 不提供交互能力标记，扩展命令不列入提示。OMP 命令目录依赖已配置并可访问的 channel HTTP 接口，目录不可用时输入框仍可正常使用。

聊天输入框在本机按聊天保存提交过的文本，默认每个聊天最多保留 100 条。光标在输入框首行时按 ↑ 打开输入历史；已有草稿作为搜索内容，上下键选择，Enter、Tab 或点击取回，Esc 关闭。列表内可调整历史上限。历史记录反映提交尝试，不代表消息已送达；文本和提及信息明文保存在 `~/.oco/data/octo-buddy.sqlite`，请按聊天内容保护。存储不可用时，输入历史会显示错误。

仍可读取的旧版临时历史会按聊天导入数据库；应用退出后已从内存消失的记录无法导入。

点击聊天状态中的工作目录可在 Zed 打开该目录；shared 工作区打开其共享入口目录。目录及 Zed 本地或 SSH 连接信息由 Channel 状态接口提供，使用 Channel 的 `OMP_CHANNEL_OCTO_ZED_MODE` 及对应 SSH 配置；未配置时目录仅作展示。SSH 使用本机配置并要求非交互式认证。

## Zed

内置插件为明确的本地文件链接提供 Zed 操作，支持行号。点击群聊或子区消息中的 `zed://ssh/` 文件链接时，增强器读取该聊天当前绑定工作目录，通过链接中的 SSH 连接解析工作目录和文件的真实路径，并在 Zed 的对应项目中打开文件。文件须位于绑定目录内；当前聊天不可识别、状态接口不可用、SSH 连接失败或文件不属于该目录时显示失败。SSH 使用本机配置并要求非交互式认证。

远程工作区需要 Zed 1.29.1 Preview 或包含同主机多 SSH 路径修复的后续版本。安装在 `/Applications/Zed Preview.app` 或 `~/Applications/Zed Preview.app` 的 Preview 优先用于远程工作区；其他 Zed 链接和本地文件沿用原有选择方式。路径和链接作为独立参数传递，不作为本地 shell 命令运行。

## 验证

```sh
PLAYWRIGHT_SKIP_BROWSER_GC=1 bunx playwright install chromium
bun run test
bun run typecheck
bun run test:integration
```

集成验收启动已安装的 OctoBuddy，使用临时用户目录和临时 Zed 记录器，不使用真实登录资料或真实 Zed。插件宿主基于 electron-webext 的固定版本维护；支持的扩展 API 以实际实现和验收为准，不保证兼容任意 Chrome 扩展。
