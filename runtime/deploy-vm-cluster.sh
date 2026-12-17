#!/usr/bin/env bash

if [ -z "${BASH_VERSION:-}" ]; then
    if command -v bash >/dev/null 2>&1; then
        exec bash "$0" "$@"
    else
        echo "ERR: 需要 bash，但当前环境未找到 bash" >&2
        exit 1
    fi
fi

set -euo pipefail

# ============================================================
#  本地编译 + 一键部署 runtime-server 到 3 台 VMware 虚拟机集群
#
#  在 Windows 侧 Git Bash 中执行（不经 WSL）：
#      ./runtime/deploy-vm-cluster.sh              # 编译 + 部署 + 状态（默认 all）
#      ./runtime/deploy-vm-cluster.sh status       # 只看集群状态
#      ./runtime/deploy-vm-cluster.sh logs node2   # 看某节点日志
#
#  集群拓扑（每台 VM 一个节点进程，systemd 常驻）：
#      node1 192.168.137.50  node-1  REST 8091 / gRPC 9101
#      node2 192.168.137.51  node-2  REST 8092 / gRPC 9102
#      node3 192.168.137.52  node-3  REST 8093 / gRPC 9103
#
#  控制面 PostgreSQL 复用宿主机（实际运行在 WSL 内），VM 侧经
#  192.168.137.1:5432 访问：PG 本身已 listen_addresses='*' 且 pg_hba
#  放行 0.0.0.0/0，缺的只是 Windows 侧端口中继（portproxy）+ 入站放行，
#  由本脚本 pg 子命令补齐（需要一次 UAC 提权）。
#
#  控制面共识层（Ratis，端口 19870/VM 互通）三种运行形态：
#    默认            store=jdbc，PG 事实源（现状）
#    SHADOW_RAFT_ENABLED=true   store=jdbc + Raft 影子双写比对（S2 灰度）
#    RUNTIME_STORE_MODE=raft    store=raft，共识事实源 + PG 只读投影（S3）
#  纪律：/var/lib/ww-node/raft 禁止随 VM 磁盘快照回滚（Raft 日志分叉）；
#  重置节点 = 清空该目录后重启（以空状态追快照重新加入）。
#
#  首次运行需要 root 密码（默认 123456）把本机公钥装到 VM，之后全部走
#  密钥认证；plink/pscp 只用于这一次性动作。每台 VM 只有 3G 内存，
#  JVM 堆默认 1g（VM_JAVA_OPTS 可覆盖）。
#
#  每次构建顺序固定为：pnpm 构建前端 → Maven 打包 jar。前端 vite 的
#  outDir 直接指向 server/src/main/resources/static，顺序颠倒会把旧
#  bundle 打进 jar（曾出现部署后节点仍在提供上一次的前端产物）。
# ============================================================

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "$REPO_ROOT"

# -----------------------------------------------------------
# 可变配置（均可用环境变量覆盖，无需改脚本）
# -----------------------------------------------------------
VM_USER="${VM_USER:-root}"
VM_PASSWORD="${VM_PASSWORD:-123456}"          # 仅首次装公钥时使用
SSH_OPTS="-o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10"

# 节点表：名称|IP|节点ID|REST端口|gRPC端口
NODE_SPECS=(
    "node1|192.168.137.50|node-1|8091|9101"
    "node2|192.168.137.51|node-2|8092|9102"
    "node3|192.168.137.52|node-3|8093|9103"
)

APP_DIR="${VM_APP_DIR:-/opt/ww-node}"                  # 程序目录
DATA_DIR="${VM_DATA_DIR:-/var/lib/ww-node}"            # cache/storage 数据目录
ENV_FILE="/etc/ww-node/node.env"
UNIT_NAME="${VM_UNIT_NAME:-ww-node}"
JAR_REMOTE="$APP_DIR/app/runtime-server.jar"

# 集群侧看到的数据库地址 = 宿主机在 VMnet8 上的地址（VM 可达）
DB_LAN_HOST="${VM_DB_LAN_HOST:-192.168.137.1}"
DB_LAN_PORT="${VM_DB_LAN_PORT:-5432}"
# 控制面共识层（Ratis）Raft 端口：VM 互通，store=raft / 影子模式使用
RAFT_PORT="${RAFT_PORT:-19870}"
VM_SUBNET="${VM_SUBNET:-192.168.137.0/24}"
# 默认用独立库，避免与本地 Docker 集群的 ww 库产生同名节点（node-1..3）互相污染
DB_NAME="${VM_DB_NAME:-ww_cluster}"
PG_USER="${VM_DB_USER:-postgres}"
PG_PASSWORD="${VM_DB_PASSWORD:-jw3344...}"
WSL_CD="--cd /"           # WSL 默认 root 目录不可达，psql 会打印 chdir 噪声

JAVA_OPTS="${VM_JAVA_OPTS:--Xms512m -Xmx1024m -XX:MaxDirectMemorySize=256m -Dfile.encoding=UTF-8}"
STORAGE_DRIVES="${DATA_DIR}/storage/d1,${DATA_DIR}/storage/d2"
REPLICATION_FACTOR="${VM_REPLICATION_FACTOR:-2}"
MIGRATION_MAX_CONCURRENT="${VM_MIGRATION_MAX_CONCURRENT:-4}"
# CACHE key 数上限（<=0 = 不做 key 数淘汰）；验证「突破 10 万」时用 VM_CACHE_MAX_SIZE=0 覆盖
CACHE_MAX_SIZE="${VM_CACHE_MAX_SIZE:-100000}"

JAR_FILE="runtime/server/target/runtime-server-1.0-SNAPSHOT.jar"
UI_DIR="runtime/runtime-ui"
STATIC_ASSETS_DIR="runtime/server/src/main/resources/static/assets"

ADMIN_USER="${RUNTIME_ADMIN_USER:-admin}"
ADMIN_PASSWORD="${RUNTIME_ADMIN_PASSWORD:-admin123}"

FW_RULE_NAME="ww-vm-cluster-pg"
HEALTH_WAIT_SECONDS="${VM_HEALTH_WAIT_SECONDS:-120}"
LOG_LINES="${LOG_LINES:-80}"

SSH_BIN="$(command -v ssh || true)"
SCP_BIN="$(command -v scp || true)"
[ -n "$SSH_BIN" ] && [ -n "$SCP_BIN" ] || { err "未找到 ssh/scp（需在 Git Bash 中执行）"; exit 1; }

TOKEN_DIR=$(mktemp -d)
trap 'rm -rf "$TOKEN_DIR"' EXIT

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

# 用 printf 的 %s 输出消息体：echo -e 会把 Windows 路径里的 \a \b \r 等
# 当成转义序列，导致日志中 JDK/Maven 路径显示错乱
log()  { printf '\033[0;32m[INFO]\033[0m  %s\n' "$*"; }
warn() { printf '\033[1;33m[WARN]\033[0m  %s\n' "$*"; }
err()  { printf '\033[0;31m[ERR]\033[0m   %s\n' "$*"; }

# 失败时打印行号与命令，避免 set -e 静默退出难以定位
trap 'err "脚本异常退出：第 ${LINENO} 行命令失败 → ${BASH_COMMAND}"' ERR

# -----------------------------------------------------------
# 节点表访问与选择
# -----------------------------------------------------------
node_field() { echo "$1" | cut -d'|' -f"$2"; }
name_of_ip() {
    local spec
    for spec in "${NODE_SPECS[@]}"; do
        [ "$(node_field "$spec" 2)" = "$1" ] && { node_field "$spec" 1; return 0; }
    done
    echo "$1"
}

# 按名称/IP 过滤；want 为空或 all 返回全部；无匹配则报错退出
select_specs() {
    local want="${1:-all}" spec out=()
    for spec in "${NODE_SPECS[@]}"; do
        if [ "$want" = "all" ] || [ -z "$want" ] \
           || [ "$want" = "$(node_field "$spec" 1)" ] || [ "$want" = "$(node_field "$spec" 2)" ]; then
            out+=("$spec")
        fi
    done
    if [ ${#out[@]} -eq 0 ]; then
        err "未知节点: $want（可选 node1|node2|node3|all 或 IP）"
        exit 1
    fi
    printf '%s\n' "${out[@]}"
}

# -----------------------------------------------------------
# SSH / SCP 封装
# -----------------------------------------------------------
# -n 必须带：脚本大量使用 `while read spec; do vm_ssh ...; done < <(select_specs)`，
# ssh 默认会读走 stdin，导致循环只处理第一个节点就把剩余节点"吃掉"。
# scp 不接受 -n，所以只加在这里。
vm_ssh() {
    local ip="$1"; shift
    # shellcheck disable=SC2086
    "$SSH_BIN" -n $SSH_OPTS "${VM_USER}@${ip}" "$@"
}

vm_put() {
    local src="$1" ip="$2" dst="$3"
    # shellcheck disable=SC2086
    "$SCP_BIN" $SSH_OPTS -q "$src" "${VM_USER}@${ip}:${dst}"
}

find_plink() {
    local c
    for c in plink plink.exe "/c/Program Files (x86)/PuTTY/plink.exe" "/c/Program Files/PuTTY/plink.exe" \
             "/c/Program Files (x86)/PuTTY/plink" "/c/Program Files/PuTTY/plink"; do
        if command -v "$c" >/dev/null 2>&1 || [ -f "$c" ]; then
            echo "$c"; return 0
        fi
    done
    return 1
}

# 首次：用密码把本机公钥装到 VM；之后所有调用走密钥（无密码、无交互）
ensure_ssh_key() {
    local ip="$1" pub plink
    if vm_ssh "$ip" true >/dev/null 2>&1; then
        return 0
    fi
    if [ ! -f "$HOME/.ssh/id_rsa.pub" ] && [ ! -f "$HOME/.ssh/id_ed25519.pub" ]; then
        log "本机无 SSH 密钥，正在生成 ..."
        ssh-keygen -t ed25519 -N '' -f "$HOME/.ssh/id_ed25519" >/dev/null
    fi
    pub=$(cat "$HOME/.ssh/id_rsa.pub" 2>/dev/null || cat "$HOME/.ssh/id_ed25519.pub")
    if ! plink=$(find_plink); then
        err "$ip 免密未配置且未找到 plink（PuTTY），无法用密码装公钥"
        err "请手工执行: ssh-copy-id ${VM_USER}@${ip}"
        return 1
    fi
    log "$ip 首次认证：用密码安装本机公钥（之后不再需要密码）..."
    # 主机键未知时 plink 会交互确认，管道喂 y；已缓存则该提示不出现
    if ! echo y | "$plink" -ssh -pw "$VM_PASSWORD" "${VM_USER}@${ip}" \
        "mkdir -p ~/.ssh && chmod 700 ~/.ssh; grep -qF '$pub' ~/.ssh/authorized_keys 2>/dev/null || echo '$pub' >> ~/.ssh/authorized_keys; chmod 600 ~/.ssh/authorized_keys" >/dev/null 2>&1; then
        err "$ip 公钥安装失败，请检查 IP 与密码（VM_PASSWORD）"
        return 1
    fi
    vm_ssh "$ip" true >/dev/null 2>&1 || { err "$ip 密钥认证仍然失败"; return 1; }
    log "$ip 免密可用 ✓"
}

check_ssh_all() {
    local spec ip bad=""
    for spec in "${NODE_SPECS[@]}"; do
        ip=$(node_field "$spec" 2)
        ensure_ssh_key "$ip" || bad="$bad $ip"
    done
    # 必须写成 if：末尾的 [ -n "$bad" ] && {...} 会让函数返回非零，
    # 被调用方（case 分支的普通命令）在 set -e 下直接终止脚本
    if [ -n "$bad" ]; then
        err "以下 VM 无法登录:${bad}；请确认已开机、凭据正确"
        exit 1
    fi
}

# -----------------------------------------------------------
# 本地编译：Windows Maven + JDK 21
# -----------------------------------------------------------
to_win_path() {
    if command -v cygpath >/dev/null 2>&1; then
        cygpath -w "$1"
    else
        echo "$1" | sed -E 's|^/([a-z])|\U\1:|; s|/|\\|g'
    fi
}

find_win_jdk21() {
    local d
    for d in /d/jdks/corretto-21* /d/jdks/dragonwell-21* \
             "/c/Program Files/Java/jdk-21"* "/c/Program Files/Amazon Corretto/jdk21"*; do
        if [ -f "$d/bin/java.exe" ]; then
            to_win_path "$d"
            return 0
        fi
    done
    return 1
}

find_win_mvn() {
    local m
    if m=$(command -v mvn.cmd 2>/dev/null) && [ -n "$m" ]; then
        to_win_path "$m"
        return 0
    fi
    for m in "/d/maven/apache-maven-3.9.0/bin/mvn.cmd" "/d/maven/apache-maven-3.3.9/bin/mvn.cmd"; do
        [ -f "$m" ] && { to_win_path "$m"; return 0; }
    done
    [ -f "runtime/mvnw.cmd" ] && { echo "runtime\mvnw.cmd"; return 0; }
    return 1
}

find_pnpm() {
    local c
    for c in pnpm pnpm.cmd; do
        if command -v "$c" >/dev/null 2>&1; then echo "$c"; return 0; fi
    done
    return 1
}

# 前端产物由 vite 直接输出到 server/src/main/resources/static（vite.config.ts 的
# outDir + emptyOutDir），因此必须在 Maven 打包之前构建，否则 jar 里是旧 bundle
build_ui() {
    log "构建前端 runtime-ui ..."
    local pnpm stale
    [ -d "$UI_DIR" ] || { err "未找到前端目录 $UI_DIR"; exit 1; }
    pnpm=$(find_pnpm) || {
        err "未找到 pnpm（runtime-ui 通过 pnpm 构建）"
        err "安装: corepack enable && corepack prepare pnpm@latest --activate"
        exit 1
    }
    # node_modules 缺失，或 package.json/lock 比它新，才需要安装（pnpm install 在 Windows 上耗时明显）
    stale=""
    if [ ! -d "$UI_DIR/node_modules" ]; then
        stale=1
    elif [ -n "$(find "$UI_DIR/package.json" "$UI_DIR/pnpm-lock.yaml" -newer "$UI_DIR/node_modules" 2>/dev/null)" ]; then
        stale=1
    fi
    if [ -n "$stale" ]; then
        log "检测到依赖缺失或 package.json/lock 已变更，正在 pnpm install ..."
        "$pnpm" -C "$UI_DIR" install || { err "$UI_DIR 依赖安装失败"; exit 1; }
    fi
    if ! "$pnpm" -C "$UI_DIR" build; then
        err "前端构建失败（pnpm build = vue-tsc 类型检查 + vite build）"
        err "可单独复现: cd ${UI_DIR} && pnpm build"
        exit 1
    fi
    local bundle
    bundle=$(ls "$STATIC_ASSETS_DIR"/index-*.js 2>/dev/null | head -1)
    [ -n "$bundle" ] || { err "前端构建结束但未产出 $STATIC_ASSETS_DIR/index-*.js"; exit 1; }
    log "前端构建完成 ✓  $(basename "$bundle")（$(date -r "$bundle" '+%F %T')）"
}

build_jar() {
    log "开始本地编译 runtime-server jar ..."
    local jdk mvn
    build_ui
    jdk=$(find_win_jdk21 || true)
    [ -n "$jdk" ] || {
        err "未找到 JDK 21（项目要求 maven.compiler.release=21）"
        err "已探测: D:\\jdks\\*21*、C:\\Program Files\\Java\\jdk-21*、C:\\Program Files\\Amazon Corretto\\jdk21*"
        exit 1
    }
    mvn=$(find_win_mvn || true)
    [ -n "$mvn" ] || { err "未找到 Maven（mvn.cmd / mvnw.cmd 均不可用）"; exit 1; }
    log "JDK:    $jdk"
    log "Maven:  $mvn"

    # PATH 上的 java 可能是 1.8，必须在子进程内钉死 JAVA_HOME；
    # .mvn/jvm.config 的 stdout.encoding=GBK 正是为 Windows 控制台准备的，无需覆盖。
    # 走临时 .bat 而不是 cmd.exe /c "..."：Git Bash 到 cmd.exe 的引号传递会把
    # \" 原样带进去，导致 mvn.cmd 路径变成 '\"D:\...\mvn.cmd\"' 而无法识别
    local bat win_bat rc=0
    bat=$(mktemp -u); bat="${bat}.bat"
    {
        echo '@echo off'
        echo "set \"JAVA_HOME=$jdk\""
        echo "call \"$mvn\" -f runtime/server -DskipTests -B clean package"
        echo 'exit /b %ERRORLEVEL%'
    } > "$bat"
    win_bat=$(to_win_path "$bat")
    cmd.exe //c "$win_bat" || rc=$?
    rm -f "$bat"
    if [ "$rc" -ne 0 ]; then
        err "编译失败（退出码 $rc）"
        [ -f "$JAR_FILE" ] || exit 1
        warn "将沿用旧 jar（不是最新代码）: $JAR_FILE"
        return 0
    fi
    [ -f "$JAR_FILE" ] || { err "编译结束但未找到 jar: $JAR_FILE"; exit 1; }
    log "编译完成 ✓  $(to_win_path "$PWD/$JAR_FILE")  $(du -h "$JAR_FILE" | awk '{print $1}')  ($(date -r "$JAR_FILE" '+%F %T'))"
}

# -----------------------------------------------------------
# 宿主机 PostgreSQL 对 VM 开放：建库 + 端口中继 + 入站放行
#
# WSL2 NAT 模式下 VM 看到的 192.168.137.1 是 Windows 的 VMnet8 网卡，
# 必须靠 netsh portproxy 把 5432 转进 WSL。WSL IP 每次重启可能变化，
# 故每次都按当前 WSL IP 校正中继；netsh 需管理员权限，非提权 shell 会
# 弹一次 UAC 完成「中继 + 防火墙」两件事。
# -----------------------------------------------------------
# WSL 里以 postgres 用户跑 psql：wsl.exe 会先打印一行 chdir 失败噪声
# （-u postgres 无法进入 Windows 侧当前目录），它与 psql 输出混在一起会污染
# "SELECT 1" 这类结果判定，因此统一过滤 stderr 噪声并保留 psql 退出码
wsl_psql() {
    local out rc
    out=$(wsl.exe -u "$PG_USER" $WSL_CD -- psql "$@" 2>&1); rc=$?
    printf '%s\n' "$out" | tr -d '\r' | grep -v 'chdir(' || true
    return "$rc"
}

validate_db_name() {
    case "$DB_NAME" in
        *[!a-zA-Z0-9_]*) err "数据库名含非法字符: $DB_NAME"; exit 1 ;;
    esac
}

create_db_if_absent() {
    validate_db_name
    local exists
    exists=$(wsl_psql -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='$DB_NAME'" | head -1)
    if [ "$exists" = "1" ]; then
        log "控制面数据库已存在: $DB_NAME"
    else
        wsl_psql -d postgres -c "CREATE DATABASE $DB_NAME" | tail -2 || { err "创建数据库 $DB_NAME 失败"; exit 1; }
        log "已创建控制面数据库: $DB_NAME（rt_* 表由节点启动时幂等 bootstrap）"
    fi
    # 兜底：VM 侧进程异常死亡时 portproxy 会留下半开 TCP，PG 里表现为
    # "idle in transaction" 的僵尸 backend 并持有行锁——滚更时新节点的
    # ALTER TABLE（ACCESS EXCLUSIVE）会无限期阻塞在它后面（曾导致部署超时）。
    # 库级 120s 超时让 PG 自动回收这类泄漏事务。
    wsl_psql -d postgres -c "ALTER DATABASE $DB_NAME SET idle_in_transaction_session_timeout = '120s'" >/dev/null \
        || log "WARN: 设置 idle_in_transaction_session_timeout 失败（可忽略）"
}

portproxy_target() {
    netsh interface portproxy show v4tov4 2>/dev/null | tr -d '\r' \
        | awk -v a="$DB_LAN_HOST" -v p="$DB_LAN_PORT" '$1==a && $2==p {print $3; exit}'
}

firewall_rule_exists() {
    netsh advfirewall firewall show rule name="$FW_RULE_NAME" 2>/dev/null | tr -d '\r' | grep -q "$FW_RULE_NAME"
}

run_elevated_netsh() {
    local wsl_ip="$1" bat win_bat
    bat=$(mktemp -u); bat="${bat}.cmd"
    cat > "$bat" <<EOF
@echo off
netsh interface portproxy delete v4tov4 listenaddress=$DB_LAN_HOST listenport=$DB_LAN_PORT >nul 2>&1
netsh interface portproxy add v4tov4 listenaddress=$DB_LAN_HOST listenport=$DB_LAN_PORT connectaddress=$wsl_ip connectport=$DB_LAN_PORT
netsh advfirewall firewall delete rule name="$FW_RULE_NAME" >nul 2>&1
netsh advfirewall firewall add rule name="$FW_RULE_NAME" dir=in action=allow protocol=TCP localport=$DB_LAN_PORT remoteip=$VM_SUBNET
del "%~f0" >nul 2>&1
EOF
    win_bat=$(to_win_path "$bat")
    log "申请管理员权限配置端口中继与防火墙（请注意 UAC 弹窗）..."
    powershell -NoProfile -Command "Start-Process -Verb RunAs -WindowStyle Hidden -Wait -FilePath cmd.exe -ArgumentList '/c','$win_bat'" >/dev/null 2>&1 || {
        err "提权执行失败或 UAC 被取消"
        err "可手工用管理员 cmd 执行："
        err "  netsh interface portproxy add v4tov4 listenaddress=$DB_LAN_HOST listenport=$DB_LAN_PORT connectaddress=$wsl_ip connectport=$DB_LAN_PORT"
        err "  netsh advfirewall firewall add rule name=$FW_RULE_NAME dir=in action=allow protocol=TCP localport=$DB_LAN_PORT remoteip=$VM_SUBNET"
        return 1
    }
    return 0
}

prepare_pg() {
    command -v wsl.exe >/dev/null 2>&1 || command -v wsl >/dev/null 2>&1 || {
        err "未找到 wsl.exe：本脚本假设宿主机 PostgreSQL 运行在 WSL 内"
        err "若数据库在别处，请用 VM_DB_LAN_HOST/VM_DB_LAN_PORT 指定可达地址"
        exit 1
    }
    if ! wsl_psql -d postgres -tAc "SELECT 1" | grep -q '^1$'; then
        err "WSL 内 PostgreSQL 未响应，请先启动（WSL: sudo service postgresql start）"
        exit 1
    fi
    create_db_if_absent

    local wsl_ip cur
    wsl_ip=$(wsl.exe $WSL_CD -e hostname -I 2>/dev/null | tr -d '\r' | awk '{print $1}')
    [ -n "$wsl_ip" ] || { err "无法获取 WSL IP，无法建立端口中继"; exit 1; }
    log "WSL IP: $wsl_ip"

    cur=$(portproxy_target || true)
    if [ "$cur" = "$wsl_ip" ] && firewall_rule_exists; then
        log "端口中继与防火墙规则均已就绪（$DB_LAN_HOST:$DB_LAN_PORT -> $wsl_ip:$DB_LAN_PORT）"
    else
        [ -n "$cur" ] && [ "$cur" != "$wsl_ip" ] && warn "端口中继指向旧 WSL IP（$cur），需要刷新"
        run_elevated_netsh "$wsl_ip" || exit 1
        cur=$(portproxy_target || true)
        [ "$cur" = "$wsl_ip" ] || { err "端口中继未生效（当前: ${cur:-无}）"; exit 1; }
        log "端口中继已建立: $DB_LAN_HOST:$DB_LAN_PORT -> $wsl_ip:$DB_LAN_PORT ✓"
    fi

    # 端到端验证必须由 VM 侧发起：本机 127.0.0.1 通不代表局域网通。
    # 刚建立的防火墙规则/端口中继有秒级生效延迟，每台重试至多 ~18 秒再判定
    local spec ip name try ok=0 reached total=${#NODE_SPECS[@]} bad=""
    while read -r spec; do
        ip=$(node_field "$spec" 2); name=$(node_field "$spec" 1)
        reached=0
        for try in 1 2 3 4 5 6; do
            if vm_ssh "$ip" "timeout 3 bash -c 'echo > /dev/tcp/$DB_LAN_HOST/$DB_LAN_PORT'" >/dev/null 2>&1; then
                reached=1
                break
            fi
            sleep 3
        done
        if [ "$reached" -eq 1 ]; then
            ok=$((ok + 1))
        else
            bad="$bad $name"
        fi
    done < <(select_specs all)
    if [ "$ok" -eq 0 ]; then
        err "$total 台 VM 均无法连接 $DB_LAN_HOST:$DB_LAN_PORT"
        err "请检查 VMnet8 是否被安全软件拦截，或修正 VM_DB_LAN_HOST 后重跑: $0 pg"
        exit 1
    fi
    if [ -n "$bad" ]; then
        err "以下 VM 无法连接数据库:$bad"
        err "该节点启动会失败（连不上控制面），请先排查其网络：$0 logs <节点名>"
        exit 1
    fi
    log "VM -> 宿主机 PostgreSQL 连通性 OK（$ok/$total）"
}

# -----------------------------------------------------------
# 节点配置：env 文件 + systemd unit
# -----------------------------------------------------------
render_env() {
    local ip="$1" node_id="$2" http_port="$3" grpc_port="$4"
    local voters="" spec entry
    for spec in "${NODE_SPECS[@]}"; do
        entry="$(node_field "$spec" 3)@$(node_field "$spec" 2):${RAFT_PORT}"
        voters="${voters:+$voters,}$entry"
    done
    cat <<EOF
# 由 deploy-vm-cluster.sh 生成，勿手工编辑（下次部署会覆盖）
# 时序参数与本地 runtime/docker-compose.yml 对齐，资源按 3G/台收敛
# store 模式：jdbc（默认）/ raft（共识事实源）；部署时 RUNTIME_STORE_MODE=raft 切换
RUNTIME_STORE=${RUNTIME_STORE_MODE:-jdbc}
# 控制面共识层（Ratis 嵌入式 Raft）：voters = 三 VM 内嵌，端口 ${RAFT_PORT}
# 纪律：raft 数据目录禁止用旧磁盘快照回滚（日志分叉）；重置节点 = 清空目录后重启
RUNTIME_RAFT_VOTERS=${voters}
RUNTIME_RAFT_STATE_DIR=${DATA_DIR}/raft
# S2 影子双写（store=jdbc 时的灰度验证开关）
RUNTIME_SHADOW_RAFT_ENABLED=${SHADOW_RAFT_ENABLED:-false}
SPRING_DATASOURCE_URL=jdbc:postgresql://${DB_LAN_HOST}:${DB_LAN_PORT}/${DB_NAME}
SPRING_DATASOURCE_USERNAME=${PG_USER}
SPRING_DATASOURCE_PASSWORD=${PG_PASSWORD}
RUNTIME_NODE_ID=${node_id}
RUNTIME_NODE_HOST=${ip}
RUNTIME_NODE_GRPC_PORT=${grpc_port}
SERVER_PORT=${http_port}
TZ=Asia/Shanghai
RUNTIME_HEARTBEAT_INTERVAL_MS=500
RUNTIME_SUSPECT_AFTER_MISSES=2
RUNTIME_DEAD_AFTER_MISSES=4
RUNTIME_SCHEDULER_TTL_MS=5000
RUNTIME_SCHEDULER_RENEW_INTERVAL_MS=1000
RUNTIME_SCHEDULER_RECONCILE_INTERVAL_MS=500
RUNTIME_REBALANCE_COOLDOWN_MS=3000
RUNTIME_REPLICATION_FACTOR=${REPLICATION_FACTOR}
RUNTIME_HEALING_GRACE_PERIOD_MS=30000
RUNTIME_MIGRATION_MAX_CONCURRENT=${MIGRATION_MAX_CONCURRENT}
RUNTIME_CAPABILITIES_CACHE_DESIRED=true
RUNTIME_CAPABILITIES_CACHE_AOF_ENABLED=true
RUNTIME_CAPABILITIES_CACHE_MAX_SIZE=${CACHE_MAX_SIZE}
RUNTIME_CAPABILITIES_CACHE_DATA_DIR=${DATA_DIR}/cache
RUNTIME_CAPABILITIES_STORAGE_DESIRED=true
RUNTIME_CAPABILITIES_STORAGE_DRIVES=${STORAGE_DRIVES}
# 节点监控（rt_node_metric 时序采集→PG→SSE）：VM 资源收敛口径
# 5s 采样 ≈ 1.7 万行/节点/天（约 5MB/天）；保留 14 天控盘；页面"监控设置"可热改
RUNTIME_MONITOR_ENABLED=true
RUNTIME_MONITOR_INTERVAL_SECONDS=5
RUNTIME_MONITOR_RETENTION_DAYS=14
JAVA_OPTS=${JAVA_OPTS}
EOF
}

render_unit() {
    local name="$1" ip="$2"
    cat <<EOF
# 由 deploy-vm-cluster.sh 生成，勿手工编辑
[Unit]
Description=WW runtime node (${name} @ ${ip})
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=root
EnvironmentFile=${ENV_FILE}
WorkingDirectory=${DATA_DIR}
# sh -c 包一层：systemd 对 \$JAVA_OPTS 的展开不做词切分，必须交给 shell 拆分
ExecStart=/bin/sh -c 'exec /usr/bin/java \$JAVA_OPTS -jar ${JAR_REMOTE}'
Restart=always
RestartSec=5
# 停机发 SIGTERM 并留足优雅下线时间（撤注册/释放租约/刷 AOF），避免被同伴判异常死亡
KillSignal=SIGTERM
TimeoutStopSec=40
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
EOF
}

# VM 的 apt 走宿主机 7890 代理，偶发 502 Bad Gateway；
# Acquire::Retries 让 apt 自己重试抓取，外层再重试整条命令
apt_install_jdk21() {
    local ip="$1" name="$2" try
    for try in 1 2 3; do
        if vm_ssh "$ip" "DEBIAN_FRONTEND=noninteractive apt-get update -qq -o Acquire::Retries=3 \
            && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq -o Acquire::Retries=3 openjdk-21-jre-headless"; then
            return 0
        fi
        warn "$name apt 安装 OpenJDK 21 失败（第 $try/3 次）"
        sleep 3
    done
    err "$name 安装 openjdk-21-jre-headless 失败：VM 经宿主机代理(192.168.137.1:7890)访问 apt 源不通"
    err "可先手工验证: $0 logs $name  或  ssh root@${ip} 'apt-get update'"
    return 1
}

ensure_jdk21() {
    local ip="$1" name="$2" major
    if ! vm_ssh "$ip" "java -version" >/dev/null 2>&1; then
        log "$name 无 Java，正在通过 apt 安装 OpenJDK 21 ..."
        apt_install_jdk21 "$ip" "$name" || return 1
        return 0
    fi
    major=$(vm_ssh "$ip" "java -version 2>&1 | head -1" | sed -E 's/.*version "([0-9]+).*/\1/')
    if [ "${major:-0}" -ge 21 ] 2>/dev/null; then
        log "$name 已有 Java $major ✓"
        return 0
    fi
    log "$name Java 版本 $major 不满足要求，正在安装 OpenJDK 21 ..."
    apt_install_jdk21 "$ip" "$name" || return 1
}

init_node() {
    local spec name ip node_id http_port grpc_port tmp_env tmp_unit
    spec="$1"
    name=$(node_field "$spec" 1); ip=$(node_field "$spec" 2)
    node_id=$(node_field "$spec" 3); http_port=$(node_field "$spec" 4); grpc_port=$(node_field "$spec" 5)

    log "初始化 $name ($ip) ..."
    ensure_jdk21 "$ip" "$name" || return 1
    vm_ssh "$ip" "mkdir -p $APP_DIR/app $DATA_DIR/cache $DATA_DIR/storage/d1 $DATA_DIR/storage/d2 $(dirname "$ENV_FILE")"

    tmp_env=$(mktemp); tmp_unit=$(mktemp)
    render_env "$ip" "$node_id" "$http_port" "$grpc_port" > "$tmp_env"
    render_unit "$name" "$ip" > "$tmp_unit"
    vm_put "$tmp_env"  "$ip" "$ENV_FILE"  || { err "$name 上传 $ENV_FILE 失败"; rm -f "$tmp_env" "$tmp_unit"; return 1; }
    vm_put "$tmp_unit" "$ip" "/etc/systemd/system/${UNIT_NAME}.service" || { err "$name 上传 systemd unit 失败"; rm -f "$tmp_env" "$tmp_unit"; return 1; }
    rm -f "$tmp_env" "$tmp_unit"
    vm_ssh "$ip" "systemctl daemon-reload && systemctl enable ${UNIT_NAME}.service >/dev/null 2>&1"
    log "$name 初始化完成 ✓  JDK + systemd(${UNIT_NAME}.service, 开机自启)"
}

init_nodes() {
    local spec
    while read -r spec; do init_node "$spec" || exit 1; done < <(select_specs all)
}

# -----------------------------------------------------------
# 健康检查 / 状态查询
# -----------------------------------------------------------
node_healthy() {
    curl -s -o /dev/null -w "%{http_code}" --max-time 4 "http://${1}:${2}/rt/health" 2>/dev/null | grep -q '^200$'
}

wait_healthy() {
    local ip="$1" port="$2" name="$3" waited=0
    while [ "$waited" -lt "$HEALTH_WAIT_SECONDS" ]; do
        if node_healthy "$ip" "$port"; then
            log "$name 已就绪 ✓  http://${ip}:${port}/rt/health"
            return 0
        fi
        sleep 3; waited=$((waited + 3))
    done
    err "$name 在 ${HEALTH_WAIT_SECONDS}s 内未就绪（REST :${port}）"
    return 1
}

_node_token() {
    local ip="$1" port="$2" cache="${TOKEN_DIR}/token-${1}-${2}" body token
    [ -s "$cache" ] && { cat "$cache"; return 0; }
    body=$(curl -s --max-time 5 -X POST "http://${ip}:${port}/api/auth/login" \
        -H 'Content-Type: application/json' \
        -d "{\"username\":\"${ADMIN_USER}\",\"password\":\"${ADMIN_PASSWORD}\"}" 2>/dev/null || true)
    token=$(echo "$body" | sed -n 's/.*"token":"\([^"]*\)".*/\1/p')
    [ -n "$token" ] || return 1
    printf '%s' "$token" > "$cache"
    echo "$token"
}

_auth_get() {
    local ip="$1" port="$2" path="$3" cache="${TOKEN_DIR}/token-${1}-${2}" token body
    token=$(_node_token "$ip" "$port") || return 1
    body=$(curl -s --max-time 5 -H "Authorization: Bearer ${token}" "http://${ip}:${port}${path}" 2>/dev/null || true)
    if [ -z "$body" ]; then
        rm -f "$cache"
        token=$(_node_token "$ip" "$port") || return 1
        body=$(curl -s --max-time 5 -H "Authorization: Bearer ${token}" "http://${ip}:${port}${path}" 2>/dev/null || true)
    fi
    [ -n "$body" ] || return 1
    echo "$body"
}

# /rt/nodes 中 state=ACTIVE 的节点数（curl 瞬时失败兜底为 0，避免 pipefail 静默退出）
active_count() {
    local n
    n=$(_auth_get "$1" "$2" "/rt/nodes" 2>/dev/null | grep -o '"state":"ACTIVE"' | wc -l | tr -d ' ' || true)
    echo "${n:-0}"
}

# 输出 "role|leader"；认证不可用时 role=unknown
node_role() {
    local ip="$1" port="$2" body leader
    body=$(_auth_get "$ip" "$port" "/rt/status" 2>/dev/null || true)
    [ -n "$body" ] || { echo "unknown|-"; return 0; }
    leader=$(echo "$body" | sed -n 's/.*"leader":"\([^"]*\)".*/\1/p')
    if echo "$body" | grep -q '"isLeader":true'; then
        echo "LEADER|${leader:--}"
    else
        echo "follower|${leader:--}"
    fi
}

# -----------------------------------------------------------
# 滚动部署：一次一个节点，等它健康再下一个
# -----------------------------------------------------------
deploy_node() {
    local spec name ip http_port
    spec="$1"
    name=$(node_field "$spec" 1); ip=$(node_field "$spec" 2); http_port=$(node_field "$spec" 4)

    log "部署 $name ($ip)：上传 jar ($(du -h "$JAR_FILE" | awk '{print $1}')) ..."
    # 先停再覆盖：jar 被 JVM 持有，热替换会影响正在加载的类；.prev 保留上一版便于回滚
    vm_ssh "$ip" "systemctl stop ${UNIT_NAME}.service >/dev/null 2>&1 || true; [ -f '$JAR_REMOTE' ] && cp -f '$JAR_REMOTE' '${JAR_REMOTE}.prev' || true"
    vm_put "$JAR_FILE" "$ip" "$APP_DIR/app/runtime-server.jar.new" || { err "$name jar 上传失败"; return 1; }
    vm_ssh "$ip" "mv -f $APP_DIR/app/runtime-server.jar.new $JAR_REMOTE && systemctl start ${UNIT_NAME}.service"
    if ! wait_healthy "$ip" "$http_port" "$name"; then
        err "$name 启动失败，最近日志："
        vm_ssh "$ip" "journalctl -u ${UNIT_NAME}.service -n 30 --no-pager" 2>&1 | tail -32 || true
        return 1
    fi
}

deploy_nodes() {
    local spec total=${#NODE_SPECS[@]}
    while read -r spec; do deploy_node "$spec" || exit 1; done < <(select_specs all)

    log "等待成员关系收敛：每个节点看到 $total 个 ACTIVE 节点（最多 90 秒）..."
    local round all_ok s ip port act
    for round in $(seq 1 30); do
        all_ok=1
        while read -r s; do
            ip=$(node_field "$s" 2); port=$(node_field "$s" 4)
            act=$(active_count "$ip" "$port")
            [ "$act" -eq "$total" ] || all_ok=0
        done < <(select_specs all)
        if [ "$all_ok" -eq 1 ]; then
            log "集群已收敛：$total 节点互见 ACTIVE ✓"
            return 0
        fi
        sleep 3
    done
    warn "成员关系未完全收敛，请执行: $0 status 查看，或 $0 logs <节点名> 排查"
}

# -----------------------------------------------------------
# 前端产物一致性：节点服务的 bundle 必须与本地构建产物同名，
# 否则跑的是旧 jar（沿用 deploy-runtime.sh 的同款校验思路）
# -----------------------------------------------------------
verify_static() {
    local local_bundle local_name spec ip served mismatch=0
    local_bundle=$(ls "${STATIC_ASSETS_DIR}/"index-*.js 2>/dev/null | head -1 || true)
    [ -n "$local_bundle" ] || { warn "本地无前端构建产物 index-*.js，跳过一致性校验"; return 0; }
    local_name=$(basename "$local_bundle")
    while read -r spec; do
        ip=$(node_field "$spec" 2); port=$(node_field "$spec" 4)
        served=$(curl -s --max-time 5 "http://${ip}:${port}/" 2>/dev/null | grep -o 'assets/index-[^"]*\.js' | head -1 || true)
        if [ "$served" != "assets/${local_name}" ]; then
            err "$(name_of_ip "$ip") 提供 ${served:-<无>}，与本地 ${local_name} 不一致（jar 可能不是最新）"
            mismatch=1
        fi
    done < <(select_specs all)
    [ "$mismatch" -eq 0 ] || { err "静态资源校验未通过"; return 1; }
    log "静态资源校验通过 ✓  各节点均提供 ${local_name}"
}

# -----------------------------------------------------------
# 状态展示
# -----------------------------------------------------------
show_status() {
    local want="${1:-all}" total spec name ip node_id http_port grpc_port code role act
    total=${#NODE_SPECS[@]}
    echo "=============================================="
    echo "  WW runtime VM 集群状态"
    echo "=============================================="
    echo ""
    while read -r spec; do
        name=$(node_field "$spec" 1); ip=$(node_field "$spec" 2)
        node_id=$(node_field "$spec" 3); http_port=$(node_field "$spec" 4); grpc_port=$(node_field "$spec" 5)
        # curl 失败时自己就打印 000，不能再 || echo 000（会得到 000000）
        code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 4 "http://${ip}:${http_port}/rt/health" 2>/dev/null || true)
        [ -n "$code" ] || code=000
        if [ "$code" != "200" ]; then
            echo -e "  ${name}  ${ip}:${http_port}  ${RED}不可达 (HTTP ${code})${NC}  node-id=${node_id} gRPC=${grpc_port}"
            continue
        fi
        role=$(node_role "$ip" "$http_port")
        if [ "${role%%|*}" = "unknown" ]; then
            echo -e "  ${name}  ${ip}:${http_port}  ${GREEN}存活${NC}  ${YELLOW}集群详情不可用（核对 ${ADMIN_USER} 凭据，见 RUNTIME_ADMIN_PASSWORD）${NC}"
            continue
        fi
        act=$(active_count "$ip" "$http_port")
        echo -e "  ${name}  ${ip}:${http_port}  ${GREEN}健康${NC}  role=${role%%|*}  leader=${role##*|}  ACTIVE=${act}/${total}  node-id=${node_id}"
    done < <(select_specs "$want")
    echo ""
    local first_ip="" first_port=""
    while read -r spec; do
        ip=$(node_field "$spec" 2); http_port=$(node_field "$spec" 4)
        [ -z "$first_ip" ] && { first_ip="$ip"; first_port="$http_port"; }
        echo "  管理界面:  http://${ip}:${http_port}/  ($(node_field "$spec" 1))"
    done < <(select_specs all)
    echo "             登录账号默认 ${ADMIN_USER} / ${ADMIN_PASSWORD}"
    echo "  控制面库:  ${DB_LAN_HOST}:${DB_LAN_PORT}/${DB_NAME}（宿主机 WSL PostgreSQL）"
    echo "  故障注入:  $0 stop node1   /   $0 start node1"
    echo ""
}

# -----------------------------------------------------------
# 子命令实现
# -----------------------------------------------------------
cmd_all() {
    local skip_build=0 want=all arg
    for arg in "$@"; do
        case "$arg" in
            --skip-build) skip_build=1 ;;
            *) want="$arg" ;;
        esac
    done
    local start_ts
    start_ts=$(date +%s)
    check_ssh_all
    if [ "$skip_build" -eq 1 ]; then
        [ -f "$JAR_FILE" ] || { err "jar 不存在: $JAR_FILE（去掉 --skip-build 先编译）"; exit 1; }
        log "跳过编译，使用现有 jar（$(date -r "$JAR_FILE" '+%F %T')）"
    else
        build_jar
    fi
    # 本地 Docker 集群与 VM 集群同用 node-1..3：共库会让两侧互相看见并争夺 leader。
    # 默认已用独立库规避，仅显式指向 ww 时提醒。
    if [ "$DB_NAME" = "ww" ] && curl -s -o /dev/null --max-time 2 http://127.0.0.1:8091/rt/health 2>/dev/null; then
        warn "VM 集群正使用本地 Docker 集群的库(ww)，且本地 node-1 仍在运行：节点身份会冲突"
        warn "建议 ./runtime/deploy-runtime.sh down，或改用 VM_DB_NAME=ww_cluster 重新部署"
    fi
    prepare_pg
    init_nodes
    deploy_nodes
    echo ""
    verify_static || true
    echo ""
    log "一键部署完成 ✓  总耗时 $(( $(date +%s) - start_ts )) 秒"
    show_status "$want"
}

cmd_logs() {
    local want="${1:-all}" spec name ip
    while read -r spec; do
        name=$(node_field "$spec" 1); ip=$(node_field "$spec" 2)
        echo "===== $name ($ip) ====="
        vm_ssh "$ip" "journalctl -u ${UNIT_NAME}.service -n ${LOG_LINES} --no-pager" 2>&1 | tail -n "$((LOG_LINES + 1))" || true
    done < <(select_specs "$want")
}

cmd_ctl() {
    local action="$1" want="${2:-all}" spec name ip
    while read -r spec; do
        name=$(node_field "$spec" 1); ip=$(node_field "$spec" 2)
        log "$action $name ($ip)"
        vm_ssh "$ip" "systemctl $action ${UNIT_NAME}.service"
    done < <(select_specs "$want")
}

cmd_undeploy() {
    local purge=0 want=all arg
    for arg in "$@"; do
        case "$arg" in
            --purge) purge=1 ;;
            *) want="$arg" ;;
        esac
    done
    local spec name ip
    echo -e "${RED}将从 VM 移除 ${UNIT_NAME}.service 与 ${APP_DIR}${NC}"
    [ "$purge" -eq 1 ] && echo -e "${RED}并删除数据目录 ${DATA_DIR}（cache/storage 数据不可恢复）${NC}"
    printf "确认执行? [y/N] "
    read -r ans
    case "$ans" in y|Y|yes|YES) ;; *) echo "已取消"; return 0 ;; esac
    while read -r spec; do
        name=$(node_field "$spec" 1); ip=$(node_field "$spec" 2)
        log "下线 $name ($ip) ..."
        vm_ssh "$ip" "systemctl stop ${UNIT_NAME}.service >/dev/null 2>&1 || true; \
            systemctl disable ${UNIT_NAME}.service >/dev/null 2>&1 || true; \
            rm -f /etc/systemd/system/${UNIT_NAME}.service ${ENV_FILE}; \
            systemctl daemon-reload; rm -rf $APP_DIR"
        if [ "$purge" -eq 1 ]; then
            warn "$name 删除数据目录 $DATA_DIR"
            vm_ssh "$ip" "rm -rf $DATA_DIR"
        fi
        log "$name 已下线 ✓"
    done < <(select_specs "$want")
}

cmd_purge_db() {
    validate_db_name
    echo -e "${RED}将清空 ${DB_NAME} 库中全部 rt_* 表（节点注册/放置/租约/迁移/日志）${NC}"
    printf "确认执行? [y/N] "
    read -r ans
    case "$ans" in y|Y|yes|YES) ;; *) echo "已取消"; return 0 ;; esac
    cmd_ctl stop all
    local tables list
    tables=$(wsl_psql -d "$DB_NAME" -tA -c "SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename LIKE 'rt\\_%'" | grep . || true)
    if [ -z "$tables" ]; then
        log "无 rt_* 表，数据库已是初始状态 ✓"
        return 0
    fi
    list=$(echo "$tables" | paste -sd, -)
    wsl_psql -d "$DB_NAME" -v ON_ERROR_STOP=1 -c "TRUNCATE TABLE ${list} RESTART IDENTITY CASCADE" | tail -2 || { err "清空失败"; exit 1; }
    log "数据库已清空 ✓  表: $(echo "$tables" | tr '\n' ' ')"
    warn "节点数据目录未清理：库与盘不一致时请同时执行 $0 undeploy --purge"
}

show_usage() {
    echo "用法: $0 {all|build|build-ui|pg|init|deploy|status|logs|start|stop|restart|verify|undeploy|purge-db} [节点名]"
    echo ""
    echo "  all [节点]      构建前端 + 编译 jar → 打通数据库 → 初始化 VM → 滚动部署 → 状态（默认，一键）"
    echo "                  --skip-build  复用现有 jar（同时跳过前端构建）"
    echo "  build           构建前端 → 编译 runtime-server jar（自动定位 pnpm + JDK 21 + Maven）"
    echo "  build-ui        仅构建前端（vite 产物直接落 server/src/main/resources/static）"
    echo "  pg              创建 ${DB_NAME} 库 + 配置端口中继/防火墙（会弹 UAC）"
    echo "  init            VM 上装 OpenJDK 21、建目录、写 systemd 服务并设为开机自启"
    echo "  deploy          上传 jar 并滚动重启（不重新构建）"
    echo "  status [节点]   健康 / 角色 / leader / ACTIVE 数"
    echo "  logs  [节点]    journalctl 日志，LOG_LINES=300 可调行数"
    echo "  start|stop|restart [节点]   控制节点进程"
    echo "  verify          校验各节点提供的前端产物与本地构建一致"
    echo "  undeploy [节点] [--purge]   移除服务与程序目录（--purge 连数据目录一起删）"
    echo "  purge-db        清空 ${DB_NAME} 的 rt_* 表（需确认，会先停节点）"
    echo "  hashcheck       跨节点共识状态机哈希互比（T4.3 门禁：分叉即告警）"
    echo ""
    echo "节点名: node1 | node2 | node3 | all（也可直接用 IP）"
    echo "可覆盖: VM_PASSWORD / VM_DB_NAME / VM_JAVA_OPTS / VM_REPLICATION_FACTOR /"
    echo "        VM_HEALTH_WAIT_SECONDS / VM_CACHE_MAX_SIZE(<=0 不限 key 数) /"
    echo "        RUNTIME_ADMIN_PASSWORD / LOG_LINES"
}

# -----------------------------------------------------------
# hashcheck：登录各节点取 /rt/consensus/status 的 stateHash 互比。
# 一致 = 状态机副本收敛；不一致 = apply 非确定性分叉（P0 级，立即排查）。
# mode=off 表示该节点未启用共识层（store=jdbc 且未开影子）。
# -----------------------------------------------------------
cmd_hashcheck() {
    local spec ip http_port name hashes="" first="" diverged=0
    for spec in "${NODE_SPECS[@]}"; do
        name="$(node_field "$spec" 1)"; ip="$(node_field "$spec" 2)"; http_port="$(node_field "$spec" 4)"
        local body mode hash term leader
        body=$(_auth_get "$ip" "$http_port" "/rt/consensus/status" 2>/dev/null || true)
        if [ -z "$body" ]; then
            err "$name: 状态端点不可达（节点未运行或未部署新版本）"
            diverged=1
            continue
        fi
        mode=$(echo "$body"   | sed -n 's/.*"mode":"\([^"]*\)".*/\1/p')
        hash=$(echo "$body"   | sed -n 's/.*"stateHash":"\([^"]*\)".*/\1/p')
        term=$(echo "$body"   | sed -n 's/.*"currentTerm":\([0-9-]*\).*/\1/p')
        leader=$(echo "$body" | sed -n 's/.*"leaderReady":\([a-z]*\).*/\1/p')
        log "$name: mode=$mode leaderReady=$leader term=${term:--} hash=${hash:0:16}…"
        if [ "$mode" = "off" ] || [ -z "$hash" ]; then
            continue
        fi
        if [ -z "$first" ]; then
            first="$hash"
        elif [ "$first" != "$hash" ]; then
            err "$name: 状态哈希分叉！$first != $hash"
            diverged=1
        fi
        hashes="${hashes}x"
    done
    if [ "$diverged" -ne 0 ]; then
        err "hashcheck 未通过：存在分叉或不可达节点"
        return 1
    fi
    if [ -n "$first" ]; then
        log "hashcheck 通过：${#hashes} 个共识节点状态哈希一致"
    else
        log "hashcheck 跳过：所有节点 mode=off（未启用共识层）"
    fi
}

case "${1:-all}" in
    # 无参数走默认分支，此时 $#=0，`shift` 会返回非零并被 set -e 拦下
    # （bash: shift: shift count out of range），所以这里不 shift 而是切片
    all)      cmd_all "${@:2}" ;;
    build)    build_jar ;;
    build-ui) build_ui ;;
    pg)       check_ssh_all; prepare_pg ;;
    init)     check_ssh_all; init_nodes ;;
    deploy)   shift; check_ssh_all
              [ -f "$JAR_FILE" ] || { err "jar 不存在，请先: $0 build"; exit 1; }
              init_nodes; deploy_nodes; show_status "${1:-all}" ;;
    status)   shift; show_status "${1:-all}" ;;
    logs)     shift; cmd_logs "${1:-all}" ;;
    start)    check_ssh_all; cmd_ctl start "${2:-all}" ;;
    stop)     check_ssh_all; cmd_ctl stop "${2:-all}" ;;
    restart)  check_ssh_all; cmd_ctl restart "${2:-all}" ;;
    verify)   verify_static ;;
    undeploy) shift; cmd_undeploy "$@" ;;
    purge-db) cmd_purge_db ;;
    hashcheck) cmd_hashcheck ;;
    -h|--help|help) show_usage ;;
    *)        show_usage; exit 1 ;;
esac
