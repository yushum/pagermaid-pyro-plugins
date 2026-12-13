# PagerMaid-Pyro Plugins

> PagerMaid-Pyro 自用插件合集。

## 📦 插件列表

| 插件名称 | 简述 | 说明 |
| :--- | :--- | :--- |
| `autodelplus` | 自动清理消息 | 设置当前聊天或全局的消息自动删除定时，支持排除特定聊天、远程管理和重启恢复。详见 [使用说明](autodelplus/DES.md)。 |
| `summarize_user` | 用户画像分析 | 将指定用户的发言发送给配置的 OpenAI 兼容 API，支持远程群组、分段分析和取消。密钥和地址只能在收藏夹中配置。详见 [使用说明](summarize_user/DES.md)。 |
| `linkcopy` | 按链接复制消息 | 按单个链接或链接区间复制文字和媒体。`-s` 只取相册中的指定项，`-v` 只发指定视频、不带配文，`-c`（`--comments`）可同时复制原频道和关联讨论组身份发出的评论。支持相册、视频封面、文件传输进度、停止下载和可选的区间断点；复制成功后自动删除进度消息。详见 [使用说明](linkcopy/DES.md)。 |

## 🚀 如何安装

1. 首先，在 Telegram 的任意聊天中向你的 PagerMaid-Pyro 发送以下命令，将本仓库添加为第三方源：

```text
,apt_source add https://raw.githubusercontent.com/yushum/pagermaid-pyro-plugins/master
```

2. 添加源后，使用以下命令安装对应的插件：

```text
,apt install autodelplus
,apt install summarize_user
,apt install linkcopy
```

## 📝 许可证

本项目插件遵循 PagerMaid-Pyro 的开源规范，自由使用。
