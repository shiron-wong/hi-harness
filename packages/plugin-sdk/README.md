# @hh/plugin-sdk

渠道注册可通过 `managementHttp` 声明一个独立的 POST 管理入口。该入口经具备 `channels:manage` 的插件调用，接收宿主解析的当前账号和 Agent 上下文，可在渠道适配器连接前完成授权准备。渠道负责按身份隔离在途操作并在部署关闭时取消。

Channel Worker 直接由渠道插件创建。插件通过 `start({ intervalMs, timing, timeoutMs?, input }, context)` 声明周期（支持静态毫秒数或动态函数）与同步任务输入，`sync(groupId?)` 加入指定或全部已注册组的当前周期槽，`run()` 处理后台读取，`maxConcurrency` 可限制单线程并发度（如多个慢速采集组共享同一线程串行执行）。SDK 在启动前登记任务，用正常定时器保证原节奏、独立检查补起漏启动；执行无进展 90 秒或超过整轮期限时取消，5 秒未退出则强制终止。恢复总等待预算为 30 秒，确认旧线程退出后重建；不等待旧父侧回调。若平台未确认线程退出，则按时报告终止超时，收到退出后恢复，不能同时运行两代线程。

Worker 的周期和后台状态通过 `reportSyncStatus(status, kind)` 进入 Host 现有诊断。`syncGroups` 只映射采集组与展示来源，Host 不读取插件周期；旧 `pollingGroups` 仍服务未迁移的适配器，不能和 `syncGroups` 混用。已接入 SDK 的插件不再声明 Runtime 轮询。

旧写入结果允许迟到，事件沿既有 request_id 去重。提交回调必须把 run.signal 传给 `saveCheckpoint`，异步返回后继续修改插件状态前也检查该 signal；取消后的旧任务不得推进检查点。插件内部串行队列须随取消释放占用，恢复读回属于新任务，不能成为重建前置等待。SDK 不重试未知结果的外发消息，也不重启共享数据库或 Runtime。

`createChannelWorker` 为一个采集组复用一个执行线程，可信入口由 `serveChannelWorker` 执行来源采集。Worker 通过 `request` 访问插件允许的授权或通知，通过 `commit` 提交检查点与事件；具体数据、来源协议和操作由插件解释。同组后台任务可并行，每次 run 隔离信号和回复。提交回调不得包含来源网络读取，采集函数须等待提交确认。能力适用于受信采集代码，不是任意插件代码沙箱。

采集组 `sourceIds` 映射展示来源，一个来源只能归属一组。插件按可选组键 loadCheckpoint/saveCheckpoint，来源状态布局和旧检查点迁移归插件。状态仅含阶段、时间、计数和安全错误，不得携带消息正文或凭据。分组不改变事件发布和交付契约。

声明式 Pet 通过 `InstalledPlugins.pets(registry)` 暴露只读目录及素材接口；不加载模块或加入 Agent extensions。加载时校验定义、图片、文件哈希和内容 digest，默认 Pet 不可缺失或禁用；可选坏包单独显示不可用。协议及注册步骤见 [Pet 插件指南](../../docs/development/pet-plugins.md)。

共同工厂为 `PluginDefinition<T, C>.create(context)`，`PluginRegistry` 管理注册元数据和 hh.json 静态策略；分别保留以下宿主，不把不同运行环境强行套入同一个生命周期。

| 类型             | 上下文和返回值                             | 管理与生命周期                                                    |
| ---------------- | ------------------------------------------ | ----------------------------------------------------------------- |
| PA extension     | PluginHostContext → PluginLifecycle / void | 每 Agent 的 create/start/stop、持久启停、HTTP/Prompt/Storage/推送 |
| channel          | ChannelPluginContext → ChannelAdapter      | ChannelHost 的连接、start/stop、publish/checkpoint；SDK 采集恢复  |
| runtime          | 具体 Runtime 上下文 → Harness Extension    | RuntimeHost 挂载，原生安装/卸载及 SDK hooks 保持独立              |
| agent-definition | 配置工厂上下文 → AgentDefineProvider       | agent.provider 选择，进程级创建与 close                           |

PA PluginHost 只接收 extension；ChannelHost 只接收 channel；RuntimeHost 注册 hh-goals 原生扩展。Agent 配置 Provider 由单独目录选择，不接受每 Agent 启停。registry 公布 manifest、安装状态、配置来源与启用策略，不泄露静态参数。loadInstalledPlugins 从部署者的可信本地清单创建延迟工厂，管理请求不能提交代码路径。

PluginHostContext 支持 namespaced HTTP、幂等主聊推送、顺序 Prompt transforms，以及明确授权 collection 的 afterRead/beforeWrite/beforeDelete；list 应用读取 hooks。 Runtime 装配在合并会话设置后，以 `runtime.system@1.0.0` 标识调用现有 Prompt transform 扩展点处理原生 systemPrompt；它不是独立落盘模板。插件应按 id 区分稳定系统指令和单轮消息，稳定指令不要包含每轮变化的数据，以免触发原生 Session 替换。原始事务、revision 与 Outbox 标识归 Storage。账号级事务、插件控制账本和 Goal/Task 专用接口不被 KV hooks 劫持。

会话准备诊断分别计时首次或共享的插件初始化等待，以及每个 Prompt hook 的执行，使用 manifest ID 标识插件。

插件 JSON 大小限制应用于插件 API 输入与实际拦截器返回值；内部 Storage 写入沿用 Storage 契约，不受插件大小限制。

包装存储的 `canReuse` 对任何已注册插件获准拦截的集合均返回 false，即使插件当前未启用，避免读取转换或启停在数据库版本未变时留下旧结果；其他集合沿用底层版本检查。该方法不暴露给插件 KV API。

包装存储的 `getItem` 只在当前事务没有适用的 afterRead 时委托底层缓存；否则每次先执行完整读取 hooks 再选取字段，返回 JSON 独立值，不缓存转换结果。启停沿用事务期间的 hook lease；该方法不暴露给插件 KV API。

列表、批量查询和诊断流直接对底层已返回的记录应用 `afterRead`，不按 ID 再读一遍；没有适用读取 hook 时直接使用原结果。转换保留原始 ID、revision、查询顺序及分页游标，返回 null 的记录从结果中隐藏，不补读填满页面。Run 摘要在完整详情上执行读取 hook 后再提取 run。插件调用顺序、输入隔离及事务期间的启停等待规则与单条读取一致。

配置/desiredEnabled 按 tenant/account/Agent 持久化；hh.json enabled/config 是进程级策略，覆盖实例设置但不回写原账本。create/start 期间注册能力，启用持久提交后开放调用；失败撤销注册，disable 先拒绝新调用再排空在途调用，最后 stop。scaffold 不能启用。插件是同进程受信代码，不是沙箱。

保留 release 的 Authorization/OAuth、Decision HTTP 工具与 Channel publish/checkpoint 契约。Goal 执行和 Run 派发的 PA hooks 只预留 FuturePluginHookMap，尚无对应调度介入。公开 API 在 api.ts、registry.ts，宿主依赖在 ports.ts。

DecisionProvider 的第三个参数 `recordRequest` 接收请求正文原文。HTTP Provider 将它传给 `createDecisionHttpClient` 返回的发送函数；传输层只序列化一次，等待记录完成后发送同一字符串。记录失败时不发送请求，Header 和凭据不进入记录。

原生选择题协议使用 `boundedDecisionRequest` 依据各自的请求正文控制总长和单题长度，只裁剪共享输入。

DecisionProviderPlugin.desktop 提供可序列化的显示名、说明、认证方式、默认模型及输入约束；不包含配置回调或凭据。桌面只读取发行安装清单描述，保存由选中插件 parseConfig 验证。ChannelPluginFactory.desktop 承担本插件的安装配置打包和迁移；具体字段见 [装载协议](../../docs/api/plugin-loading-ui.md)。

DecisionProvider 的第三个参数 `recordRequest` 接收请求正文原文。HTTP Provider 将它传给 `createDecisionHttpClient` 返回的发送函数；传输层只序列化一次，等待记录完成后发送同一字符串。记录失败时不发送请求，Header 和凭据不进入记录。

[插件协议与示例](../../docs/api/plugins-mvp.md) · [配置](../../docs/api/configuration.md)。验收覆盖生命周期、跨 Agent 隔离、禁用排空、事务回滚与静态参数保密。

ChannelPluginContext.publishBatch 原子发布一组独立事件；ChannelDeployment.pollIntervalMs 声明宿主轮询间隔，不提供时按推送或设备来源运行。轮询按账号/PA及连接独立执行，关闭时等待在途工作；来源内部的攒批策略归插件。

AccountLoginProvider 可提供 isAuthenticated(context)，由账号认证边界检查该主体的 Provider 本地登录态。返回 false 时会话要求重新登录；省略时沿用 hi harness 自身会话认证。该检查不打开浏览器、不向页面返回凭据；具体持久化由插件决定。

登录完成结果可带 Provider 核实的 email，宿主仅用它识别并升级旧的邮箱默认显示名；不要把客户端声称的邮箱当作 Provider 资料。具体姓名拼接由来源适配器负责，界面与上下文共用最终显示名。

动态安装目录与 UI 协议见 [插件装载与界面扩展](../../docs/api/plugin-loading-ui.md)。`@hh/plugin-sdk/browser` 仅导出浏览器 mount/unmount 契约与贡献组合逻辑，不引入 Node/Storage。插件 UI 支持按端选择独立入口，PC 已实现页面和 Tab 的新增/受限覆盖。插件默认值可被 Agent 持久设置覆盖，强制静态策略仍优先。

Extension 可通过 tools.register 注册工具，PluginHost.tools 并入当前 PA 的统一 ToolService，沿现有 Runtime 工具桥调用。events.get 读取当前调用者可见的原始事件；channels.deliver 和 channels.invokeTool 委托已有 ChannelHost，继续应用连接和身份校验。这些能力各需显式 grant，禁用时随插件调用一起排空。宿主不创建模型会话或执行业务判断。

storage.list 仅查询当前插件的私有 collection，沿用 Storage 分页和读取 hooks。列表返回 value 与 revision，业务 id 由插件保存在 value 中。ToolInvocation、ToolResult、ToolService 的共同类型归 @hh/contracts；@hh/tools 继续公开重导出，避免插件 SDK 依赖工具装配层。
连接详情提供 `connections.detail.<channelPluginId>` 插槽，挂载时向插件 UI 传入当前 `connectionId`。具有 `channels:manage` 授权的 extension 可通过 `channels.request` 委托 Channel 的管理接口；宿主提供当前调用身份并等待在途调用结束，来源设置和已授权查询留在 Channel，不注册为 Agent 工具。同包包含多个服务端导出时，`hhPlugin.ui.ownerExport` 指定 UI 所属的 extension 导出。

主聊提供 `chat.recommendations` 内联槽位，沿用现有 slot 发现与生命周期。仅此槽位注入可选 host，支持替换主聊草稿、读取连接和分页目标、显式保存持续关注目标；模板与交互归插件。接口与失败处理见 UI 协议。

`channels.invokeTool(name, input)` 在 channels:manage 授权下委托已注册来源工具，沿当前调用主体与完整 PA 作用域鉴权；使用 ChannelHost 现有交互式工具通道，不等待采集队列。停用仍等待在途调用，不允许保存旧 API 跨 PA 使用。主聊 host.onMessageSubmitted 可订阅人工提交开始事件，返回退订函数；事件不代表服务器已接收，卸载自动退订。

插件页面和插槽提供 `context.product.connections()` 与 `context.product.startChat(text)`：前者读取当前来源连接，后者打开主聊并沿正常发送链提交一条人工消息。卸载或身份变化后拒绝。主聊专属草稿与提交订阅仍由 context.host 提供，既有 host.connections/goals 保持兼容。

UI 导航贡献的可选 icon 由插件声明并经安装清单校验，composePluginUi 保留该声明，桌面使用内置图标或已登记的包内资源绘制。协议与可用值见插件 UI 文档。

`product.startChat(text, { submit: false })` 打开主聊并只填入可编辑草稿；省略选项仍沿正常发送链提交。

product.startChat 的 contextText 选项可携带不显示在草稿中的补充材料；用户编辑后的文字与补充材料一起发送，消息气泡通过 displayText 保留可见文案。该选项不是机密存储，执行详情仍可能包含完整输入。

AccountModelProvider 是可信发行组合注入的账号模型接入端口：models 返回安全目录及可用性，forward 接收可信账号、实际 PA/业务会话/Run 和原生协议正文。具体 SSO、固定上游和字段映射属于实现包；宿主不识别厂商 ID。目录可见性和额度不等于正式推理成功，禁止用邮箱 Header 冒充登录身份。

`createManagedPets` 将发行 Pet 目录与账号导入目录合并。ZIP 预检、摘要条件更新、删除和导出由此边界提供；tenant/account 隔离、原子文件更新经 @hh/fs。V1 导入包包含清单与单张 PNG，V2 支持清单声明的 PNG、静态 SVG 格图与 GIF 动画，不能覆盖内置 ID。账号导入的 ZIP 原样保存并受 20 MiB 上限约束，已有 Base64 文件可读取和更新。相关回归见[pet-package-lifecycle.integration.test.mjs](../../tests/plugins/pet-package-lifecycle.integration.test.mjs)。

DesktopDecisionContribution 可声明 defaultEndpoint，供模型设置在选择服务时预填地址；仅为非秘密默认值。

AccountModelProvider.runtimes 声明已适配的执行器与协议组合。发行插件提供具体声明，通用宿主按声明过滤目录并在执行时校验。

AccountModelProvider 可声明 inferenceProtocol，供 Memory 等宿主服务进行无工具单次推理；runtimes 仍只描述原生 Harness 的协议支持。认证与授权继续由账号适配器负责。

账号模型 forward 的 namespace 是可信宿主传递的观测用途：聊天使用 direct / side / goal，独立记忆推理区分 memory-compress / graph-generate；不参与访问授权。

Prompt transform 可以返回字符串，或 {text,memoryRecall}。memoryRecall 是经边界校验的结构化历史资料（source/items/partial/reason），不会自动拼进用户文本；PluginHost 在 memoryRecalls 中汇总，Runtime Service 统一进行相关性判断、去重和注入预算。系统提示转换不提供 recallInput，不触发自动召回。插件不得自行把未评分检索排序值标记为置信度。

账号模型 Provider 的 models 可按当前推理协议返回兼容目录。宿主在列出执行器模型及解析已有选择时传入相同协议；查询账号完整目录时省略协议。

`PluginHostContext.outputs.register` 在 tools:register 授权下登记带插件命名空间的输出适配器。Host.outputs(context) 只返回当前作用域已启用的渠道，执行与授权检查进入原插件调用上下文；禁用后已取得的适配器也立即失效。登记不授予任何目的地发送权限，适配器必须核验宿主绑定。

Event 队列元数据查询只选择宿主运行账本候选，inbox 条目沿读取拦截过滤；真正冻结或交付前，完整 Event/Delivery 仍通过 wrapped.get 的现有读取拦截，不通过元数据接口取得或绕过正文。

## Channel 应用与连接

插件的 deployment 负责目录发现和绑定。applications 按当前身份和搜索词返回 Application 描述，每个描述使用插件内稳定的 applicationId；宿主只持久化用户创建的 Connection。bind 可在离线状态重建连接注册项。单应用插件可以使用 singleApplication 复用既有采集、账号和授权实现。没有部署参数的插件可声明 configurationOptional，安装后就会出现在应用入口。

连接适配器通过 discover 按需返回工具和可订阅的事件，精确查询返回参数说明。invokeTool 执行当前连接的操作；settings 和 configure 展示及管理订阅。插件可继续通过详情插槽提供专用界面。外部事件进入原有 publish 和关注处理链路。

ChannelPluginDefinition 的可选字段 `toolExposure` 默认为 `discovery`，模型通过 `connections_discover` 和 `connections_execute` 使用该连接的工具。声明 `direct` 时，模型直接使用插件声明的静态工具，并通过 `connectionId` 选择账号。两种模式都可通过 `connections_subscribe` 管理适配器支持的订阅。

桌面插件可通过可选的 `PluginUiContext.showFeedback(source, message, tone, persistent?)` 在当前页面或弹窗显示本地化提示。操作指引与完成回执使用 `default`，失败和异常使用 `danger`。 缺少必需环境时调用 `showFeedback(source, message, 'danger', true)`，让用户手动关闭提示。

## 运行中安装扩展和渠道

配置 `PluginHostDependencies.packages` 后，`install(context, spec)` 为当前作用域安装并启用可信 npm 扩展。发行目录保持静态，作用域目录由 `initialize(context)` 后的 `catalog(context)` 读取。新实例在启动和设置提交成功后发布。已停用的扩展恢复时不导入模块。工具通过稳定的 `plugins_discover` 和 `plugins_execute` 按插件 ID 路由，继续沿用可用性检查、调用排空和撤销。兼容范围及示例见[插件指南](../../docs/zh/developers/plugin.md)。

`update(context, { name, checkOnly })` 通过 `packages.latestVersion` 查询已安装扩展，按 SemVer 判断是否有更新。检查模式只查询版本。更新时在独立目录安装精确版本，核对插件 ID，保留配置和启停状态。普通扩展先启动并提交新实例，再排空旧调用并释放资源。独占扩展、渠道和数据版本变化先停止旧实例，失败时尝试恢复，恢复失败单独报告。失败按包返回，其他插件继续更新。

可信 npm 扩展可在 `package.json` 的 `hhPlugin.ui` 中声明追加到桌面设置的页面。接口与发行插件复用同一份 UI 文件清单、SHA-256 校验、激活标识和资源读取授权。资源路径相对于包内 `ui/`，安装前校验完整清单，读取时再次检查内容。示例见 [测试时钟](../../tests/fixtures/clock/package.json)。

通过 `hhPlugin.permissions` 申请额外权限。`hooks.on` 只异步通知已提交的新增消息、会话变更和事件。`storage.intercept` 只允许授权的集合。`resources.interval/listen/defer` 绑定当前激活周期，宿主在中止和排空调用后执行清理。`hhPlugin.schemaVersion` 升级时，私有数据转换和插件注册信息在同一事务中提交。详见[运行中安装测试](../../tests/plugins/npm-lifecycle.integration.test.mjs)。

媒体模型配置支持插件级 `MediaService` 预设扩展、`MediaModelSettingsOptions.discoverModels` 模型发现回调，以及 `SpeechInputAdapters` / `SpeechOutputAdapters` 协议注入。内部供应商可在下游插件接入，不需要修改共用桌面界面，也不通过全局可变目录影响其他插件。具体二次开发示例见[模型供应商扩展](../../docs/zh/developers/plugin.md#在二次开发发行中扩展模型供应商)。
