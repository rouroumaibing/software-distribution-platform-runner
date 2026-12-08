#!/bin/bash
# 构建 software-distribution-platform-runner（复刻 old/go-devops build/go-devops/build.sh 打包结构）：
#   宿主机交叉编译 -> images/ 二进制 tar.gz -> 运行时镜像 + docker save
#   charts/ chart 源目录 -> 打 tgz；交付包命名规范见 docs 仓 shared/VERSIONING.md：
#   {短名}_{版本}_{架构}_{北京时间秒级时间戳}.tar.gz（如 runner_26.12.0_amd64_20261130164426.tar.gz）
# 用法: ./build.sh [version] [--amd64|--arm64]    默认 26.12.0 amd64（x86）
#       ./build.sh clean                          清理 output/
# 例:   ./build.sh 26.12.0 --arm64
set -e

PROJECT_ROOT=$(cd "$(dirname "$0")"/../..; pwd)
OUTPUTDIR="${PROJECT_ROOT}/output"
component=software-distribution-platform-runner
shortName=runner
# 交付包名时间戳：北京时间（UTC+8）秒级（docs 仓 shared/VERSIONING.md §2）
buildStamp=$(TZ=Asia/Shanghai date +%Y%m%d%H%M%S)

buildDate=$(TZ=Asia/Shanghai date +%FT%T%z)

# ----- 镜像内第三方工具二进制（vendored，镜像构建零外网依赖）-----
# Dockerfile 只 COPY 上下文 .bin/<arch>/，不下载。三档解析：
#   1. SDP_KUBECTL_BIN / SDP_HELM_BIN：显式指定现成二进制路径（受限网络节点人工备料）；
#   2. 节点本地版本化缓存 SDP_TOOL_BIN_CACHE（默认 ~/.cache/sdp-build/tool-bin/，
#      文件名 kubectl-<ver>-<arch> / helm-<ver>-<arch>）：下载一次永久复用；
#   3. 下载并落缓存：SDP_KUBECTL_BASE_URL（默认 https://dl.k8s.io；kubectl 无国内
#      原始二进制镜像）/ SDP_HELM_BASE_URL（默认 https://get.helm.sh；国内可用
#      https://mirrors.huaweicloud.com/helm，文件与官方逐字节同源）。
SDP_KUBECTL_VERSION="${SDP_KUBECTL_VERSION:-v1.30.3}"
SDP_HELM_VERSION="${SDP_HELM_VERSION:-v3.14.4}"
SDP_TOOL_BIN_CACHE="${SDP_TOOL_BIN_CACHE:-${HOME}/.cache/sdp-build/tool-bin}"

function clean(){
    rm -rf "${OUTPUTDIR}"
    echo "${component} output cleaned."
}

# ----- 入参解析 -----
function usage(){
    cat <<EOF
用法: $(basename "${0}") [version] [--amd64|--arm64]
  version   SemVer 版本号，默认 26.12.0（兼容 v 前缀，进交付包名前剥掉）
  --amd64   构建 x86_64（amd64）交付包（默认）
  --arm64   构建 arm64 交付包
  clean     清理 output/
EOF
}

version=""
arch=amd64
if [ "${1:-}" = "clean" ]; then
    clean
    exit 0
fi
while [ $# -gt 0 ]; do
    case "$1" in
        --amd64|--x86) arch=amd64 ;;
        --arm64|--arm) arch=arm64 ;;
        -h|--help) usage; exit 0 ;;
        *) if [ -z "${version}" ]; then
               version="$1"
           else
               echo "ERROR: 多余的入参 '${1}'（用法: ./build.sh [version] [--amd64|--arm64]）" >&2
               exit 1
           fi ;;
    esac
    shift
done
version=${version:-"26.12.0"}

function prepare_go_mod(){
    export GO111MODULE=on
    # 用 SDP_GOPROXY 而非裸 GOPROXY：避免节点已 set 的坏 GOPROXY（proxy.golang.org 云上不可达）被沿用（T1）
    export GOPROXY="${SDP_GOPROXY:-https://goproxy.cn,direct}"
    export GONOSUMDB='*'
    export GOSUMDB=off
    export CGO_ENABLED=0
    # ----- 共享构建缓存（PERFORMANCE-100X P-7，三仓 build.sh 同型同步）-----
    # GOCACHE/GOMODCACHE 指向仓外稳定目录（可挂 PVC/NFS 供多构建节点共享）：
    # 命中缓存时冷构建退化为热构建（模块拉取 + 全量编译 → 增量链接）。
    # 缓存键含源码内容 hash，坏缓存表现为缓存失效重编，不会产出错误产物；
    # 显式 export SDP_GOCACHE_DIR="" / SDP_GOMODCACHE_DIR="" 恢复 Go 默认。
    GOCACHE_DIR="${SDP_GOCACHE_DIR:-${HOME}/.cache/sdp-build/go-build}"
    GOMODCACHE_DIR="${SDP_GOMODCACHE_DIR:-${HOME}/.cache/sdp-build/go-mod}"
    export GOCACHE="${GOCACHE_DIR}"
    export GOMODCACHE="${GOMODCACHE_DIR}"
    mkdir -p "${GOCACHE_DIR}" "${GOMODCACHE_DIR}"
}

function prepare_build_file(){
    # output/ 双语义：根目录 {短名}_{版本}_{架构}_{时间戳}.tar.gz = 不可变交付物
    # （累积保留，消费端按包指纹引用）；staging/charts/images = 本次构建工作区，
    # 开始即清——cp -rf 只覆盖不删除，带 buildStamp 的中间产物文件名每次不同，
    # 不清则无界累积，且上次中断的残留会让「本次构建是否产出」不可判读
    rm -rf "${OUTPUTDIR}/staging" "${OUTPUTDIR}/charts" "${OUTPUTDIR}/images"
    mkdir -p "${OUTPUTDIR}"
    cp -rf "${PROJECT_ROOT}/build/runner/charts" "${OUTPUTDIR}/"
    cp -rf "${PROJECT_ROOT}/build/runner/images" "${OUTPUTDIR}/"
}

# ----- 版本渲染（2026-09-21 新增）-----
# 背景：此前 build.sh 只把 version 用在 ldflags / 镜像 tag / 文件名三处，
#       chart 内 values.yaml 的 imageAddr 与 Chart.yaml 的 version 是硬编码 v0.0.1，
#       导致发 v0.0.2 的包、chart 里仍指向 v0.0.1 镜像（交付包与镜像 tag 脱节）。
# 现在：打包前把 version 渲染进 output/charts 的副本（不动仓内源文件）。

function sed_inplace(){
    # 不用 sed -i：BSD 与 GNU 的 -i 语义不同、本机可能混装
    # （实测：GNU sed 会把 -i 后的空串当脚本、把表达式当文件名而报错），
    # 统一走「临时文件 + 覆盖」，两种平台行为一致
    local expr="$1" file="$2"
    sed "${expr}" "${file}" > "${file}.tmp" && mv "${file}.tmp" "${file}"
}

function is_semver(){
    # 严格 SemVer 2.0.0（https://semver.org/lang/zh-CN/）：MAJOR.MINOR.PATCH[-PRERELEASE][+BUILD]
    # 允许 v 前缀（git tag 约定，不属于 SemVer 本体）。
    # 字面量一律用 [.] [+] 而非 \. \+，避免 BSD / GNU 的 ERE 转义差异。
    local out
    out=$(printf '%s\n' "$1" | sed -nE '/^v?(0|[1-9][0-9]*)[.](0|[1-9][0-9]*)[.](0|[1-9][0-9]*)(-((0|[1-9][0-9]*|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*)([.](0|[1-9][0-9]*|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*))*))?([+]([0-9a-zA-Z-]+([.][0-9a-zA-Z-]+)*))?$/p')
    [ -n "${out}" ]
}

function is_pkg_name(){
    # 交付包名规范（docs 仓 shared/VERSIONING.md §2）：
    # {短名}_{SemVer 版本}_{amd64|arm64}_{14 位北京时间秒级时间戳}.tar.gz
    # 字面量一律用 [.] 而非 \.，避免 BSD / GNU 的 ERE 转义差异
    local out
    out=$(printf '%s\n' "$1" | sed -nE '/^(hub|console|runner)_(0|[1-9][0-9]*)[.](0|[1-9][0-9]*)[.](0|[1-9][0-9]*)_(amd64|arm64)_[0-9]{14}[.]tar[.]gz$/p')
    [ -n "${out}" ]
}

function resolve_pkg_identity(){
    # 版本身份 = SemVer 字符串；制品身份 = 完整交付包名（含架构与秒级时间戳）
    # v 前缀是 git tag 约定，进入制品包名前剥掉
    pkgVersion=${version#v}
    # 镜像 tag = 版本 + 构建时间戳（不可变 tag 契约）：同版本迭代重构建产出新 tag，
    # 引用唯一确定内容，节点 pullPolicy=IfNotPresent 天然安全（无需 Always 强拉）
    imageTag="${pkgVersion}.${buildStamp}"
    case "${arch}" in amd64|arm64) ;; *)
        echo "ERROR: 架构 '${arch}' 仅支持 amd64|arm64（用法: ./build.sh [version] [arch]）" >&2
        exit 1 ;;
    esac
    pkgName="${shortName}_${pkgVersion}_${arch}_${buildStamp}.tar.gz"
    if ! is_pkg_name "${pkgName}"; then
        echo "ERROR: 交付包名 '${pkgName}' 不符合命名规范（docs 仓 shared/VERSIONING.md §2）" >&2
        exit 1
    fi
    echo "== 交付包名: ${pkgName} =="
}

function render_chart_version(){
    local chartdir="${OUTPUTDIR}/charts/${component}"
    local vf="${chartdir}/values.yaml"
    local cf="${chartdir}/Chart.yaml"
    # version 会被写进 Chart.yaml（Helm 要求合法 SemVer）；非法值会让 helm lint / helm install 直接失败，
    # 故在渲染前提前失败并给出人话提示
    if ! is_semver "${version}"; then
        echo "ERROR: 版本 '${version}' 不是合法 SemVer（形如 v1.2.3 / v1.2.3-r1；参考 https://semver.org/lang/zh-CN/）" >&2
        exit 1
    fi
    local repo
    repo=$(sed -nE 's/^[[:space:]]*imageAddr:[[:space:]]*(.*):[^:]*[[:space:]]*$/\1/p' "${vf}" | head -1)
    if [ -z "${repo}" ]; then
        echo "ERROR: 未能在 ${vf} 解析 imageAddr 的仓库地址" >&2
        exit 1
    fi
    sed_inplace "s#^\([[:space:]]*imageAddr:[[:space:]]*\).*#\1${repo}:${imageTag}#" "${vf}"
    sed_inplace "s#^version: .*#version: ${version#v}#" "${cf}"
    echo "chart rendered: imageAddr=${repo}:${imageTag} chartVersion=${version#v}"
}

function build_runner(){
    mkdir -p "${OUTPUTDIR}/staging"
    pushd "${PROJECT_ROOT}" > /dev/null
    echo "== go build (linux/${arch}) ${component} =="
    # -buildvcs=false：从 tar/artifact 展开的无 .git 源码构建时，Go 默认的 VCS 戳记
    # 会直接报错退出；版本信息由 ldflags 注入，无需 VCS 戳记。
    # runnerVersion 注入 imageTag（SemVer.stamp）而非裸 SemVer：升级对账两端
    # （op.Detail = 版本矩阵 = 镜像 tag、agent_version = 二进制自报）必须同为
    # imageTag 才能相等——裸 SemVer 与可拉取 tag 是两个版本命名空间，注入裸值
    # 会让 ReconcileUpgrade 永远 mismatch（2026-12-08 E2E 演练实锤）。
    GOOS=linux GOARCH=${arch} go build -buildvcs=false -trimpath \
        -ldflags "-s -w -X main.buildDate=${buildDate} -X main.runnerVersion=${imageTag}" \
        -o "${OUTPUTDIR}/staging/${component}" ./cmd/runner
    popd > /dev/null
    if [ -f "${OUTPUTDIR}/staging/${component}" ]; then
        COPYFILE_DISABLE=1 tar --exclude '._*' --exclude '.DS_Store' -zcvf "${OUTPUTDIR}/images/${component}.tar.gz" -C "${OUTPUTDIR}/staging" "${component}"
        echo "${component} build successfully."
    else
        echo "${component} build failed."
        exit 1
    fi
}

# ---------- 容器运行时自感知分派（docker / containerd-nerdctl 双支持）----------
# k8s 1.24+ 默认 containerd、节点无 docker：构建与镜像操作按本地可用运行时分派。
# 默认 nerdctl（containerd 工具）；若环境存在 docker 命令则重赋为 docker；
# 否则保持 nerdctl；nerdctl 须已在环境中就绪，缺失直接报失败（不做自动安装）。
SDP_RUNTIME="${SDP_RUNTIME:-nerdctl}"

ensure_nerdctl() {
    # nerdctl 硬判断：环境中必须已安装 nerdctl + buildkitd，否则直接报失败。
    # （nerdctl build 依赖 buildkitd，nerdctl 不自带也不自动启动；离线节点请提前装好。）
    command -v nerdctl >/dev/null 2>&1 || {
        echo "ERROR: 当前环境无 docker，且未检测到 nerdctl，无法构建镜像。请先安装 nerdctl + buildkitd。" >&2
        exit 1
    }
    command -v buildkitd >/dev/null 2>&1 || {
        echo "ERROR: 检测到 nerdctl 但缺少 buildkitd（nerdctl build 必需），请先安装 buildkitd。" >&2
        exit 1
    }
    # --containerd-worker 为 string 型（buildkit v0.34+），必须显式赋值；裸旗标会吃掉后面的 --addr 导致 strconv.ParseBool 崩
    pgrep -x buildkitd >/dev/null 2>&1 || nohup buildkitd --containerd-worker=true --addr tcp://127.0.0.1:1234 >/var/log/buildkitd.log 2>&1 &
    export BUILDKIT_HOST=tcp://127.0.0.1:1234
}

resolve_runtime() {
    case "${SDP_RUNTIME}" in docker|nerdctl) ;; *) echo "ERROR: SDP_RUNTIME 仅支持 docker|nerdctl" >&2; exit 1 ;; esac
    if command -v docker >/dev/null 2>&1; then SDP_RUNTIME=docker; return 0; fi
    ensure_nerdctl
    nerdctl info >/dev/null 2>&1 || { echo "ERROR: containerd/nerdctl 不可达" >&2; exit 1; }
}

# vendor_tool_bin <name> <version> <explicit_path_env> <arch> <dest>
# 解析顺序见文件头 vendored 注释；解析成功保证 <dest> 为目标 arch 的可执行文件。
# curl -fSLo 非 2xx 即失败退出；下载产物先落缓存再拷贝到上下文（断点不重头）。
vendor_tool_bin() {
    local name="$1" ver="$2" explicit_env="$3" arch="$4" dest="$5"
    local cache_file="${SDP_TOOL_BIN_CACHE}/${name}-${ver}-${arch}"
    mkdir -p "$(dirname "${dest}")" "${SDP_TOOL_BIN_CACHE}"
    # 缓存有效性 = 非空（-s）。「存在」不算有效：curl 半途断连会留下 0 字节
    # 文件（2026-12-08 实锤——空 kubectl 被 shell 当空脚本解释、静默 exit 0，
    # 全部 kubectl 型任务 Job 变成无声 no-op）。
    local explicit="${!explicit_env:-}"
    if [ -n "${explicit}" ] && [ -s "${explicit}" ]; then
        cp "${explicit}" "${dest}"
        echo "== vendored ${name} from ${explicit} =="
        return 0
    fi
    if [ -s "${cache_file}" ]; then
        cp "${cache_file}" "${dest}"
        echo "== vendored ${name} from cache (${cache_file}) =="
        return 0
    fi
    rm -f "${cache_file}" # 清掉 0 字节/半截残file，给重下机会
    echo "== fetching ${name} ${ver} linux/${arch} into cache (${cache_file}) ==" >&2
    # 下载一律落 tmp 再校验后 mv：失败/半截文件绝不进缓存位
    local tmp="${cache_file}.part"
    if [ "${name}" = "helm" ]; then
        local tgz="${SDP_TOOL_BIN_CACHE}/helm-${ver}-linux-${arch}.tar.gz"
        curl -fSLo "${tgz}" \
            "${SDP_HELM_BASE_URL:-https://get.helm.sh}/helm-${ver}-linux-${arch}.tar.gz" \
            || { rm -f "${tgz}"; echo "ERROR: helm ${ver} 下载失败（受限网络请设 SDP_HELM_BIN 或预置 ${cache_file}）" >&2; exit 1; }
        tar -xzf "${tgz}" -C "${SDP_TOOL_BIN_CACHE}" "linux-${arch}/helm"
        mv "${SDP_TOOL_BIN_CACHE}/linux-${arch}/helm" "${tmp}"
        rmdir "${SDP_TOOL_BIN_CACHE}/linux-${arch}" 2>/dev/null || true
        rm -f "${tgz}"
    else
        curl -fSLo "${tmp}" \
            "${SDP_KUBECTL_BASE_URL:-https://dl.k8s.io}/release/${ver}/bin/linux/${arch}/${name}" \
            || { rm -f "${tmp}"; echo "ERROR: ${name} ${ver} 下载失败（受限网络请设 SDP_KUBECTL_BIN 或预置 ${cache_file}）" >&2; exit 1; }
    fi
    if [ ! -s "${tmp}" ]; then
        rm -f "${tmp}"
        echo "ERROR: ${name} ${ver} 下载产物为空，拒绝入缓存" >&2
        exit 1
    fi
    mv "${tmp}" "${cache_file}"
    chmod +x "${cache_file}"
    cp "${cache_file}" "${dest}"
}

sdp_build() { local ctx="$1" img="$2"; shift 2
    case "${SDP_RUNTIME}" in
        docker)  docker  build  "$@" -t "$img" "$ctx" ;;
        nerdctl) nerdctl build  "$@" -t "$img" "$ctx" ;;
    esac; }
sdp_save() {
    # nerdctl 2.x 的 save 默认输出 docker 归档格式（无 --format 旗标），直接 save
    if [ -n "${2:-}" ]; then
        case "${SDP_RUNTIME}" in
            docker)  docker  save -o "$2" "$1" ;;
            nerdctl) nerdctl save -o "$2" "$1" ;;
        esac
    else
        case "${SDP_RUNTIME}" in
            docker)  docker  save "$1" ;;
            nerdctl) nerdctl save "$1" ;;
        esac
    fi; }
sdp_inspect() { case "${SDP_RUNTIME}" in docker) docker image inspect "$1" ;; nerdctl) nerdctl image inspect "$1" ;; esac; }
sdp_pull() { case "${SDP_RUNTIME}" in docker) docker pull "$1" ;; nerdctl) nerdctl pull "$1" ;; esac; }
sdp_tag() { case "${SDP_RUNTIME}" in docker) docker tag "$1" "$2" ;; nerdctl) nerdctl tag "$1" "$2" ;; esac; }
sdp_push() { case "${SDP_RUNTIME}" in docker) docker push "$1" ;; nerdctl) nerdctl push "$1" ;; esac; }
sdp_login() { case "${SDP_RUNTIME}" in docker) docker login "$@" ;; nerdctl) nerdctl login "$@" ;; esac; }

resolve_runtime; echo "== container runtime: ${SDP_RUNTIME} =="

function build_runner_docker_image(){
    pushd "${OUTPUTDIR}/images" > /dev/null
    echo "== build ${component}:${imageTag} (linux/${arch}, runtime=${SDP_RUNTIME}) =="
    # 工具二进制 vendored 进上下文（解析顺序与缓存语义见文件头注释）：
    # 显式指定路径 → 节点本地版本化缓存 → 下载落缓存。Dockerfile 只 COPY，
    # 镜像构建对 dl.k8s.io/get.helm.sh 零网络依赖。
    vendor_tool_bin kubectl "${SDP_KUBECTL_VERSION}" SDP_KUBECTL_BIN "${arch}" ".bin/kubectl"
    vendor_tool_bin helm "${SDP_HELM_VERSION}" SDP_HELM_BIN "${arch}" ".bin/helm"
    sdp_build . "${component}:${imageTag}" --platform "linux/${arch}"
    rm -rf ".bin"
    sdp_save "${component}:${imageTag}" "${OUTPUTDIR}/images/${component}-${imageTag}.tar"
    if [ -f "${OUTPUTDIR}/images/${component}-${imageTag}.tar" ]; then
        echo "${component} build image successfully."
    else
        echo "${component} build image failed."
        exit 1
    fi
    popd > /dev/null
}

function charts_pack(){
    pushd "${OUTPUTDIR}/charts" > /dev/null
    COPYFILE_DISABLE=1 tar --exclude '._*' --exclude '.DS_Store' -zcvf "${component}-${version}.tgz" "${component}"
    if [ -f "${component}-${version}.tgz" ]; then
        echo "${component} charts pack successfully."
    else
        echo "${component} charts pack failed."
        exit 1
    fi
    popd > /dev/null
}

function pack(){
    pushd "${OUTPUTDIR}" > /dev/null
    # 交付包名规范见 docs 仓 shared/VERSIONING.md；构建入口已由 resolve_pkg_identity 校验生成
    COPYFILE_DISABLE=1 tar --exclude '._*' --exclude '.DS_Store' -zcvf "${pkgName}" charts images
    if [ -f "${pkgName}" ]; then
        echo "${component} pack successfully: ${pkgName}"
    else
        echo "${component} pack failed."
        exit 1
    fi
    popd > /dev/null
}

prepare_go_mod
prepare_build_file
resolve_pkg_identity
render_chart_version
build_runner
build_runner_docker_image
charts_pack
pack
