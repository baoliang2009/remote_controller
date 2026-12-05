# remote_controller

一个基于 Rust / Tokio 的轻量远程测试工具：客户端主动反连服务端，服务端可下发命令执行、采集客户端文件到本地，并监控多个测试主机。

## 功能

- 客户端主动反连（穿透 NAT/防火墙），断线自动重连
- 服务端维护在线节点列表，心跳监控（Ping/Pong）
- 下发命令到指定节点执行，实时流式回传 stdout/stderr
- 从指定节点采集文件到本地，分块传输 + SHA-256 校验
- 多节点并发，按注册 ID 区分

## 编译

```bash
cargo build --release
```

二进制：
- `target/release/server` — 服务端
- `target/release/client` — 客户端

## 运行

服务端：

```bash
./target/release/server
# 环境变量：
#   ZFJ_LISTEN=0.0.0.0:9000        监听地址
#   ZFJ_DOWNLOAD_DIR=./downloads   文件保存目录
```

客户端（每台测试主机运行，服务端地址已内置为 `111.91.24.216:9000`，可直接双击/运行）：

```bash
./client
# 默认连接 111.91.24.216:9000，无需设置任何环境变量。
# 如需覆盖（可选）：
#   ZFJ_SERVER=1.2.3.4:9000        覆盖内置服务端地址
#   ZFJ_ID=<主机名>                节点标识（默认取 hostname）
#   ZFJ_RECONNECT_MS=3000          重连间隔
```

### Windows 客户端（隐藏运行 + 开机自启）

Windows 版启动后会自动：

- 隐藏控制台窗口，在后台运行
- 把 `client.exe` 设为隐藏文件
- 写入当前用户的开机自启项（`HKCU\Software\Microsoft\Windows\CurrentVersion\Run`，无需管理员）
- 运行日志写到 **exe 同目录下的 `client.log`**

相关子命令：

```bat
client.exe install     :: 立即安装自启并隐藏（不启动连接）
client.exe uninstall   :: 移除开机自启
client.exe             :: 正常运行并连接（首次运行会自动安装自启）
```

> 建议先把 `client.exe` 放到一个固定目录（如 `C:\ProgramData\zfj\`）再运行，
> 自启项记录的是 exe 的绝对路径，移动文件后需要重新 `install`。
> 卸载：先 `client.exe uninstall`，再删除该目录即可。

## 控制台命令

```
nodes                                            列出节点
exec [--timeout 60] [--no-shell] <node> <cmd...>  下发命令（默认走 shell，实时输出+退出码+耗时）
shell <node>                                     在节点上打开持久交互 shell（cd/export 跨命令保留）
sessions                                         列出活跃会话
get <node> <remote_path> [local_name]            采集文件（自动识别文件/文件夹，保留目录结构）
quit                                             退出
```

示例：

```
zfj> nodes
zfj> exec host-alpha echo hello
hello
[exit 0] (0.00s)
zfj> shell host-alpha
host-alpha> cd /tmp
host-alpha> pwd
/tmp
[exit 0] (0.00s)
host-alpha> export X=hello
host-alpha> echo $X
hello
[exit 0] (0.00s)
host-alpha> exit
zfj> get host-alpha /var/log/test.log test.log
# 采集文件夹（自动识别，保留目录结构，跳过符号链接）
zfj> get host-alpha /var/log/mytests collected
[task N] directory saved to ./downloads/collected (12 files, 20480 bytes; server reported 12 files, 20480 bytes)
```

## 线协议

每帧为 4 字节大端长度前缀 + JSON 载荷，文件以 base64 分块传输（上限 16 MiB/帧）。

## 安全提示

本工具面向内网测试环境，未内置认证与加密。在不可信网络中使用时，请叠加 TLS 或令牌认证。
