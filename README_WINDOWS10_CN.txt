SendGrid Web Admin - Windows 10 CN Regular Only + Merged Recipient Pool

重要说明：
本版本已移除中文 .bat 文件名，全部改为英文文件名，避免 Windows 10 / 旧版解压软件出现文件名乱码。

功能：
- 仅保留常规邮件任务
- 删除预热计划任务板块
- 收件人池合并为一个统一池
- 收件人支持“收件人标签/来源名称”分组管理，可编辑、删除可用邮箱
- 新建常规任务时可选择指定收件人标签，只从该标签取邮箱
- 常规任务按 .env 或新建任务页面设置的随机间隔发送
- HTML 模板弹窗源码编辑
- 代理主动测试
- 标签详情
- 日志和发送明细懒加载

运行方法：
1. 安装 Python 3.10 或以上版本，并勾选 Add Python to PATH。
2. 解压本项目到英文路径，例如 D:\sendgrid_web_admin。
3. 双击 01_INSTALL_AND_START_Windows10_CN.bat。
4. 打开 http://127.0.0.1:8080。
5. 登录账号：admin。
6. 密码见启动窗口，或运行 03_SHOW_ADMIN_PASSWORD_Windows10_CN.bat。

脚本列表：
01_INSTALL_AND_START_Windows10_CN.bat        一键安装并启动
02_START_SERVER_Windows10_CN.bat             启动后台
03_SHOW_ADMIN_PASSWORD_Windows10_CN.bat      查看后台密码
04_RESET_ADMIN_PASSWORD_Windows10_CN.bat     重置后台密码
05_CHECK_ENV_AND_PORT_Windows10_CN.bat       检查环境和端口
06_REINSTALL_DEPENDENCIES_Windows10_CN.bat   重新安装依赖

注意：
- 请不要把项目放在包含特殊符号或权限受限的目录里。
- 建议路径使用英文，例如 D:\sendgrid_web_admin。
- 如果提示端口 8080 被占用，可以先关闭占用程序，或修改 .env 里的 SERVER_PORT。


链接变量功能：HTML 正文中可使用 {{link}}。新建常规任务时可填写链接变量列表，每行一个链接，系统会按邮件顺序循环分配到每封邮件。


发送速度说明：
- 常规任务默认间隔可在 .env 中通过 REGULAR_SEND_INTERVAL_MIN_MS / REGULAR_SEND_INTERVAL_MAX_MS 调整。
- 真实发信速度还受到 SendGrid API、代理、网络延迟影响。
- 本版本支持在“新建常规任务”页面直接设置任务并发数；默认值来自 REGULAR_TASK_CONCURRENCY=20。
- 如需改默认值，可编辑 .env：REGULAR_TASK_CONCURRENCY=10/20/30，保存后重启 02_START_SERVER_Windows10_CN.bat。


API 死亡检测说明：
- 发信返回 HTTP 401 会累计到对应 API 通道。
- 同一个通道 401 条数超过 5 条后，系统会先调用 SendGrid /v3/scopes 做一次二次确认。
- 只有二次确认也返回 401 时，才会把通道状态显示为“死亡”。
- 显示死亡后，该通道正在运行的任务会自动停止为 api_dead。
- 更换新的 SendGrid API Key 后，在 API 通道编辑里把状态改回 active，401 计数会自动清零。


【本版新增：主题/发件人名称轮换】
1. 新建常规任务时，“主题模板 / 主题轮换列表”可以只填一行，也可以每行一个主题。
2. 多个主题会按邮件顺序循环分配，例如第1封主题A，第2封主题B，第3封主题A。
3. “发件人名称轮换列表”可以留空，留空时使用 API 通道中的发件人名称。
4. 发件人名称填写一行表示固定名称，填写多行表示轮换名称；发件人邮箱仍使用所选通道的 from_mail。
5. 主题支持变量：{{code8}}、{{link}}、{{from_mail}}、{{from_name}}、{{to_email}}、{{to_name}}。
