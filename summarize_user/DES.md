# summarize_user

PagerMaid-Pyro 用户画像分析插件

### 功能特点：
读取指定用户在群组或频道中的发言，调用 OpenAI 兼容 API 分析话题、表达方式和活跃规律。

单次最多提取 5000 条含文字或配文的消息。搜索结果扫描上限为请求条数的 10 倍，最低 500 条、最高 10000 条，达到上限后会提示。远程分析会在当前对话显示进度和结果，无需在来源群组发送命令。仅允许本人发起；同一对话同时只能运行一个分析任务。

文本按字符数和估算 token 数分段，最多 20 段，每段约 12000 token。估算不等于具体模型的分词结果。API 需支持 `max_tokens`；分段摘要最多输出 768 token，最终分析最多 2048 token。合并阶段超出预算的摘要会被截短并提示。

分析结果仅供参考，聊天记录不足以确定用户的真实身份、性格或群外行为。候选发言会发送到配置的 API 服务，请根据聊天隐私要求选择可信服务。

### 常见用法：
- **链接分析**（支持私有群组及没有用户名的用户）：`,summarize_user -l <消息链接> [数量]`
- **远程群组分析**：`,summarize_user -g <群组ID/用户名> [数量] <目标用户>`
- **当前群内分析**：`,summarize_user [数量] [目标用户]` 或直接回复对方发送 `,summarize_user [数量]`
- **停止任务**：`,summarize_user cancel`，可中断抓取或分析，已提交给 API 的内容无法撤回。

`-g` 只支持群组、超级群组或频道；`-l` 请使用超级群组或频道的消息链接，不支持指向个人或 `?comment=` 的链接。分析讨论组发言请使用讨论组消息本身的链接。

### 进阶配置：

**请只在 Telegram 收藏夹（Saved Messages）中使用 `setapi` 和 `seturl`。** 如曾误将密钥发送到其他对话，即使已编辑或删除，也建议立即更换。

- `,summarize_user setapi <API_KEY>` — 设置 API 密钥
- `,summarize_user seturl <BASE_URL>` — 设置自定义 API 地址
- `,summarize_user setmodel <MODEL>` — 设置模型名称
- `,summarize_user setdisplay <NAME>` — 设置输出显示的模型名称
- `,summarize_user setprompt <PROMPT>` — 自定义系统提示词
- `,summarize_user showconfig` — 查看当前配置

### 更新记录：
- **1.9**：修正私有链接 ID 和来源校验，限制密钥配置场景并检查删除结果，增加扫描进度、取消命令及模型输入输出预算。
- **1.7**：长报告延续命令所在 Topic；分块请求失败后停止后续批次。
- **1.6**：修复超长输出、明文远程 API 地址和连接池泄漏，并限制单次分析分块数量。

### 指令说明：
详细指令请在 Telegram 内使用 `,help summarize_user` 查看。
