# macOS 本地开发的两种模式

本文记录 Apple Silicon macOS 上的两种 agent-compose 开发方式。

- 日常源码开发：Go daemon + Vite + Docker guest。
- 完整集成验证：Docker Compose + daemon 容器 + UI 容器。

日常修改代码时使用第一种；验证镜像、nginx、登录、Compose 网络和部署行为时使用第二种。

## 环境约定

- 后端仓库：`/Users/red256/GolandProjects/agent-compose`
- UI 仓库：`/Users/red256/GolandProjects/agent-compose/ui`
- Docker Desktop 使用 Linux/arm64
- runtime driver 使用 `docker`
- guest 镜像使用 `agent-compose-guest:latest`

macOS 没有 Linux `/dev/kvm`，不要在本机选择 BoxLite 或 MicroSandbox driver。

## 模式一：Go daemon + Vite + Docker guest

Go daemon 和 Vite 直接在 macOS 上运行。只有新建的智能体在 Docker Desktop 的 guest 容器中运行。该模式启动快，UI 支持热更新，后端适合使用 GoLand 调试。

### 首次准备

```bash
cd /Users/red256/GolandProjects/agent-compose
task prepare
docker image inspect agent-compose-guest:latest
```

如果 guest 镜像不存在，先拉取或构建对应的 Linux/arm64 镜像。

### 配置 `.env`

Go daemon 会自动读取仓库根目录的 `.env`。将下面这些本地开发配置写入：

```dotenv
DATA_ROOT=./data-dev
SANDBOX_ROOT=./data-dev/sandboxes
RUNTIME_DRIVER=docker
DEFAULT_IMAGE=agent-compose-guest:latest
DOCKER_DEFAULT_IMAGE=agent-compose-guest:latest
HTTP_LISTEN=0.0.0.0:7410
AGENT_COMPOSE_RUNTIME_BASE_URL=http://host.docker.internal:7410
```

如果 `.env` 同时用于完整 Compose，保留相对路径 `./data-dev`。Compose 会通过本地 override 将容器内的数据目录和默认镜像覆盖为适合容器的值。不要把 macOS 的绝对路径直接写入需要挂载到容器的共享 `.env`。

### 启动 Go daemon

在第一个终端执行：

```bash
cd /Users/red256/GolandProjects/agent-compose
go run ./cmd/agent-compose daemon
```

`host.docker.internal` 让 guest 容器能够访问运行在 macOS 上的 daemon。

也可以先构建后启动：

```bash
task build:agent-compose
./build/agent-compose daemon
```

### 启动 Vite UI

在第二个终端执行：

```bash
cd /Users/red256/GolandProjects/agent-compose/ui
npm ci
npm run dev:ui -- --host 127.0.0.1
```

访问 `http://127.0.0.1:5174`。Vite 会把 `/agentcompose.v1.*`、`/agentcompose.v2.*`、`/health.v1.*` 和 `/api` 请求代理到 `http://127.0.0.1:7410`。

如果 daemon 使用其他地址，通过仅用于开发服务器的变量覆盖代理目标：

```bash
AGENT_COMPOSE_DEV_BACKEND_URL=http://127.0.0.1:17410 \
  npm run dev:ui -- --host 127.0.0.1
```

该代理配置位于 UI 的 `vite.config.ts`，只对 `vite dev` 生效。执行 `npm run build:ui` 时不会把代理地址写入静态产物；生产镜像仍使用同源请求，并由 `nginx/nginx.conf` 和 UI server 转发到 daemon。因此，日常开发使用 Vite 代理，模式二用于验证生产 nginx、认证和容器网络。

### UI 响应式布局回归检查

修改运行工作台布局后，至少检查 `360`、`640`、`718 × 776`、`900`、`901`、`1130 × 887`、`1440` 和 `1600` 像素宽度。`900px` 是单列布局边界，`901–1599px` 是桌面紧凑布局，`1600px` 起恢复宽屏布局。

对话和任务模式的右侧选择面板必须满足：

- `.context-picker-panel` 不得越过 `.workbench-content` 的右边界；
- “新建对话”按钮和 `.task-selector-card` 必须完整位于选择面板内；
- 智能体摘要中的 `.summary-actions` 必须完整位于 `.workbench-summary-bar` 内，“查看详情”和“新建对话”保持单行，并在空间不足时作为一组换到父框内的下一行；
- 收窄窗口时，紧凑布局的右栏应在 `200–280px` 之间随容器收缩，不得用两个固定最小列宽撑大工作区；
- `900px` 及以下改为单列后，选择面板和卡片继续使用容器的完整可用宽度。

提交前运行：

```bash
cd /Users/red256/GolandProjects/agent-compose/ui
npm run check:ui
npm run check:server
```

Vite 热更新后仍需在真实浏览器检查以上断点；构建成功不能替代布局边界验证。

### 验证环境

```bash
curl http://127.0.0.1:7410/api/version
./build/agent-compose --host http://127.0.0.1:7410 status
./build/agent-compose --host http://127.0.0.1:7410 image inspect agent-compose-guest:latest
```

镜像检查结果应包含：

```text
store: docker
availability_status: available
platform: linux/arm64
```

### 创建智能体

在 UI 中创建智能体时使用：

```text
driver: docker
image: agent-compose-guest:latest
```

也可以使用 CLI 项目文件：

```yaml
name: mac-dev

agents:
  reviewer:
    provider: codex
    image: agent-compose-guest:latest
    driver:
      docker: {}
```

```bash
agent-compose --host http://127.0.0.1:7410 up
agent-compose --host http://127.0.0.1:7410 ps
```

### 修改与停止

UI 修改后由 Vite 自动热更新。Go 修改后停止并重新运行 `go run`。

在两个运行终端分别按 `Ctrl-C`，或者执行：

```bash
lsof -ti tcp:7410 | xargs kill
lsof -ti tcp:5174 | xargs kill
```

`data-dev/` 保存源码开发模式的数据，已加入本地 Git exclude。

## 模式二：完整 Compose 集成环境

该模式把当前后端和 UI 构建产物打进本地镜像，再启动两个容器：

```text
agent-compose:dev
agent-compose-ui:dev
```

本地开发文件：

- `docker-compose.override.yml`
- `Dockerfile.dev.local`
- `Dockerfile.ui-dev.local`

这些文件已加入 `.git/info/exclude`。override 会清除 `/dev/kvm`，使用 Docker driver，并将 UI 发布到 `127.0.0.1:8080`。

### 构建后端产物

```bash
cd /Users/red256/GolandProjects/agent-compose

CGO_ENABLED=0 GOOS=linux GOARCH=arm64 \
  go build -tags netgo,osusergo \
  -ldflags '-X agent-compose/pkg/config.BuildVersion=local-dev' \
  -o build/agent-compose-linux-arm64 ./cmd/agent-compose

mkdir -p .docker-dev
cp build/agent-compose-linux-arm64 .docker-dev/agent-compose-linux-arm64
```

### 构建 UI 产物

```bash
cd /Users/red256/GolandProjects/agent-compose/ui
npm run build:ui
mkdir -p build

CGO_ENABLED=0 GOOS=linux GOARCH=arm64 \
  go build -o build/agent-compose-ui-server-linux-arm64 \
  ./cmd/agent-compose-ui-server
```

### 启动完整环境

```bash
cd /Users/red256/GolandProjects/agent-compose
docker compose --profile with-ui up -d --build
```

访问 `http://127.0.0.1:8080`。

本地登录信息：

```text
username: admin
password: agent-compose-dev
```

查看状态和日志：

```bash
docker compose --profile with-ui ps
docker compose --profile with-ui logs -f
```

停止完整环境：

```bash
docker compose --profile with-ui down
```

`down` 不会删除 `data/` 中的持久化数据。

## 模式切换

两种模式都会使用宿主机的 7410 端口，不能同时启动。

切换到源码模式前：

```bash
docker compose --profile with-ui down
```

切换到 Compose 模式前：

```bash
lsof -ti tcp:7410 | xargs kill
lsof -ti tcp:5174 | xargs kill
```

访问地址对照：

| 模式 | UI | 后端 |
| --- | --- | --- |
| 源码开发 | `http://127.0.0.1:5174` | `http://127.0.0.1:7410` |
| 完整 Compose | `http://127.0.0.1:8080` | `http://127.0.0.1:7410` |

## 常见问题

### Compose 只启动后端，没有 UI

启动命令必须包含 profile：

```bash
docker compose --profile with-ui up -d
```

### UI 能打开但智能体启动失败

确认 guest 镜像和 Docker Desktop：

```bash
docker image inspect agent-compose-guest:latest
docker ps
```

### 出现 `/dev/kvm` 错误

确认使用了本地 `docker-compose.override.yml`，其中包含 `devices: !reset []`，且 `RUNTIME_DRIVER=docker`。

### daemon 容器无法访问 Docker

Compose 模式必须挂载 `/var/run/docker.sock:/var/run/docker.sock`。基础 `docker-compose.yml` 已包含该挂载。
