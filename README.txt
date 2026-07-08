SendGrid Web Admin Scheduler

Current package notes:
- Warm-up plan task has been removed from the UI.
- Recipient pools are merged into one unified recipient pool.
- Task management now focuses on regular mail tasks.
- Regular tasks create an immediate queue and send with configurable random intervals after start.

Basic flow:
1. Create a tag/project.
2. Create a SendGrid channel.
3. Upload recipients into the merged recipient pool.
4. Upload HTML template files.
5. Create a regular mail task and start sending.


链接变量功能：HTML 正文中可使用 {{link}}。新建常规任务时可填写链接变量列表，每行一个链接，系统会按邮件顺序循环分配到每封邮件。
