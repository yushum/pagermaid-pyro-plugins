# 插件验证

## 一键运行与 GitHub Actions

在仓库根目录执行 `sh tests/ci.sh`，需要可使用 Docker 的 Linux amd64 环境。默认使用固定摘要的 TeamPGM 官方镜像（PagerMaid 1.5.14 / Python 3.10），首次拉取需要联网，测试容器本身禁用网络、只读挂载项目，不挂载宿主机的 PagerMaid 数据目录。也可使用 `PGM_TEST_IMAGE=pagermaid-plugins:linkcopy-test sh tests/ci.sh` 验证其他兼容镜像。

`.github/workflows/tests.yml` 在推送、拉取请求和手动触发时运行同一脚本。除插件行为外，检查 `list.json` 的名称、版本格式、文件大小和说明文件。更新镜像时先核对官方来源、平台和摘要，运行完整套件后再替换固定摘要。

## 真实账号验收（不属于 CI）

仅在已获授权的独立测试账号、空白配置和指定的私有测试群进行，不使用日常账号、全局定时或真实聊天记录。不要把会话文件或密钥提交到仓库。建议按以下步骤逐一核对：

1. `autodelplus`：在测试群设置 `,autodel 30 s`，发送一条测试文本并核对删除时间。再发一条，执行 `,autodel cancel`，重启测试实例，确认第二条仍在。
2. `linkcopy`：用自己发布的测试文字、相册和视频验证单条与区间复制，核对回复、Topic、配文和封面。批量中途 `,linkcopy cancel`，检查已发送条数及断点；不要人为制造 Telegram 限流。
3. `summarize_user`：仅在收藏夹配置获准的测试接口，使用合成文本验证普通分析、确认/拒绝、超时和报告显示。对照测试服务访问日志，确认取消前未发出分析请求。最后清理测试数据和凭据。

## linkcopy 消息结构与进度验证

以下命令加载真实 PagerMaid 和 Pyrogram，运行 `test_linkcopy_payloads.py`，不使用 mock，也不会连接 Telegram：

```bash
docker run --rm --network none \
  -e PGM_PLUGIN_TESTING=1 \
  -e PGM_ALLOW_ANALYTIC=false \
  -e PGM_ERROR_REPORT=false \
  -e TMPDIR=/pagermaid/workdir/.work \
  -v "$PWD:/review:ro" \
  --entrypoint sh pagermaid-plugins:linkcopy-test \
  -c 'mkdir -p data .work; cp config.gen.yml data/config.yml; python /review/tests/run_payloads.py'
```

需要本机已有兼容测试镜像。测试覆盖批量计数、传输进度文本、缩略图选择、视频封面与播放起点、媒体上传属性，以及 MTProto 请求的序列化和反序列化。进度消息删除调用通过源码结构检查；Telegram 服务端是否接受删除、封面及相册发送，需要在线账号验证。

## 完整测试目录

`tests/run.sh` 会执行整个测试目录，其中部分用例使用 `unittest.mock` 替代 Telegram 客户端方法。上述无 mock 验证使用独立入口。

测试直接加载 PagerMaid、Pyrogram、httpx 和 SqliteDict，使用独立容器的配置与数据库。容器禁用网络，不需要 Telegram session 或 API 密钥。

在已经运行 PagerMaid 容器的主机上，从本仓库目录执行：

```bash
review_image=$(docker inspect pagermaid --format '{{.Image}}')
docker run --rm --network none \
  -e PGM_PLUGIN_TESTING=1 \
  -e PGM_ALLOW_ANALYTIC=false \
  -e PGM_ERROR_REPORT=false \
  -e TMPDIR=/pagermaid/workdir/data \
  -v "$PWD:/review:ro" \
  --entrypoint sh "$review_image" /review/tests/run.sh
```

`autodelplus` 覆盖重置失败及中断后的恢复、长标题面板限长、远程 ID 0 拒绝、分批取消时同键新任务保护、堆压缩、网络失败整批退避、数据库清理异常后的分发恢复、分批加载与新消息入队，以及 inline bot 消息过滤。

`summarize_user` 覆盖旧配置迁移、多 API 增删改查、诊断命令、临时选用与默认切换、API 报错不回显来源文本、配置脱敏、分段及长报告截断提示、密钥配置场景和删除确认、私有链接 ID 转换、来源及发送者校验、扫描上限、取消及并发保护、模型输入输出预算、长报告的 HTML 解析，以及真实 HTTP 连接失败后停止剩余批次。

自动删除回归测试还会按分发顺序执行真实注册的监听器和后续命令包装器，确认自动删除不会占用消息处理标记、阻止普通命令执行。

`linkcopy` 使用真实 Pyrogram 消息、媒体和实体类型，并校验调用参数与客户端方法签名一致。覆盖公开/私有/话题/评论链接、文字替换、相册顺序与配文实体、受保护媒体优先复用及被拒绝后的下载重传、回复位置、限流、网络失败和取消后的临时文件清理。

`linkcopy` 批量回归还覆盖文本和媒体限流等待期间取消、相册下载前的空间检查、非连续 ID 的进度游标、示例区间的 79 条视频顺序、批量读取与缺失消息跳过、文字实体与回复/话题、跨读取批次的相册去重和区间裁剪、逐条发送、进度更新、下载重传、失败中止及取消/续传位置、并发任务保护和取消后的任务清理。额外验证非频道 peer 和跨聊天结果拒绝、评论所属帖子、逐条模式续传、SQLite 断点的 Topic 隔离与清除，以及单条和批量下载的主动取消。

`linkcopy -c`（`--comments`）使用序列化的讨论串回复验证原频道和关联讨论组身份筛选、楼中楼、跨页顺序和稀疏 ID，还覆盖相册去重、回复取链接、无评论、超出扫描上限时不发送、权限错误和取消任务。

`linkcopy` 下载加速回归使用真实 FileId 编解码和原始请求序列化，校验媒体会话与发送方法签名，覆盖 4 路并发上限、乱序分块完整性、尾块、原生回退及 CDN 残片清理、短/长期限流、超时、取消后排空 worker、跨客户端的并发限制、重传元数据及进度通知失败。没有连接 Telegram，不代表真实网络吞吐量测试。

如果本机没有运行中的 PagerMaid 容器，可将上述 `review_image` 换成已有的兼容测试镜像（本次使用 `pagermaid-plugins:linkcopy-test`）；其余参数相同。

Telegram 服务器的搜索结果和消息发送需要在线账号验证；上述命令不会连接 Telegram 或发送消息。
