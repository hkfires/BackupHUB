# BackupHub

BackupHub 是一个集中式备份数据传输组件示例。`master` 作为备份控制器，为每个 `slaver` 节点分别按随机间隔通过 HTTP 拉取全量或增量备份数据流。

备份内容由内存中的确定性伪随机流生成，不扫描真实文件，不长期落盘。适合在自有环境中验证备份流量、HTTP 反向代理、日志、指标和抓包观测。

## 构建

```powershell
go build ./cmd/backuphub
```

## 配置文件

`configs` 目录只提交 `*.example.yaml` 样例文件。真实运行配置使用 `*.yaml` 文件名，并已被 Git 忽略，避免提交本地地址、token 或部署差异。

初始化本地配置：

```powershell
Copy-Item configs/master.example.yaml configs/master.yaml
Copy-Item configs/slaver.example.yaml configs/slaver.yaml
```

## 启动

启动被备份节点：

```powershell
go run ./cmd/backuphub slaver --config configs/slaver.yaml
```

启动备份控制器：

```powershell
go run ./cmd/backuphub master --config configs/master.yaml
```

只执行一次备份任务并退出：

```powershell
go run ./cmd/backuphub master --config configs/master.yaml --once
```

## Docker 部署

Docker 镜像只包含同一个 `backuphub` 二进制。每个容器实例只运行一个角色：要么是 `master`，要么是 `slaver`；不要在同一个 Compose 文件里同时拉起 master 和 slaver。容器只挂载项目根部的 `configs` 目录。

构建镜像：

```powershell
docker build -t backuphub:local .
```

运行一个 slaver 节点：

```powershell
docker run --rm -p 39081:39081 `
  -v ${PWD}/configs:/etc/backuphub:ro `
  backuphub:local slaver --config /etc/backuphub/slaver.yaml
```

或使用只包含 slaver 的 Compose 文件：

```powershell
docker compose -f compose.slaver.yaml up --build -d
```

`compose.slaver.yaml` 默认使用 `configs/slaver.yaml`。如果要部署多个 slaver 节点，在不同主机或不同目录中维护各自的 `configs/slaver.yaml` 即可。

运行 master 前，先编辑 `configs/master.yaml`，把 `slavers[].url` 改成 master 容器可访问的 slaver HTTP 地址，例如反向代理地址或各 slaver 主机地址。不要把 URL 写成 master 容器自己的 `127.0.0.1`。

运行 master：

```powershell
docker run --rm `
  -v ${PWD}/configs:/etc/backuphub:ro `
  backuphub:local master --config /etc/backuphub/master.yaml
```

或使用只包含 master 的 Compose 文件：

```powershell
docker compose -f compose.master.yaml up --build -d
```

查看日志：

```powershell
docker compose -f compose.slaver.yaml logs -f slaver
docker compose -f compose.master.yaml logs -f master
```

查看指标：

```powershell
curl http://127.0.0.1:39080/metrics
curl http://127.0.0.1:39081/metrics
```

停止对应角色：

```powershell
docker compose -f compose.slaver.yaml down
docker compose -f compose.master.yaml down
```

宿主机检查 slaver 健康状态：

```powershell
curl http://127.0.0.1:39081/healthz
```
