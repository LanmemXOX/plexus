# v0.5.0 静态 UDP 控制面

两台 Linux 设备分别调整 [a.conf](../examples/a.conf) 和 [b.conf](../examples/b.conf) 的实验口 IPv4 地址，运行 `build/bin/plexusd --net examples/a.conf` 或 `build/bin/plexusd --net examples/b.conf`。单机模式不需要 `--net`。可另写一行 `device enp3s0` 指定本机接口。

节点 ID 取 1–64，所有节点显式列出同一组 ID。`timer 100 600` 设定探活周期和失效时间，单位毫秒。每次 HELLO 发送版本范围，WELCOME 必须回显本次序号、会话标识并匹配地址和版本才建链。日志出现 `link=up` 表示双向可达，超时撤销会话，重连使用新的会话标识。仅在受控实验网使用，无认证或加密。

线格式为 52 B 小端头，一个 UDP 数据报一帧。按偏移依次为 `PLX1`、版本和类型各一字节、保留字与体长各两字节、源与目标 ID 各一字节，最后是配置指纹、两端会话、报文序号和源启动标识各八字节。HELLO 和 WELCOME 分别为类型 1 和 2，当前版本范围为 1–1。

本阶段没有业务转发。`python3 tests/cluster.py` 在回环地址上启动各自具有独立共享内存的进程进行验证。
