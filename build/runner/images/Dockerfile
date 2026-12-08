# software-distribution-platform-runner 运行时镜像（old images/Dockerfile 风格）。
# 由 build/runner/build.sh 在 output/runner/images/ 内使用。
#
# 本镜像同时是 runner 执行 Job 的统一工具载体（G-7 语义升级）：ubuntu 基座自带
# shell，另装 kubectl/helm 官方二进制 + git/curl——四个第三方 Job 镜像
# （alpine/git、curlimages/curl、alpine/helm、bitnamilegacy/kubectl）退役，
# Job 默认镜像 = 本镜像（chart 模板 default 引用 image.imageAddr，随不可变
# tag 走），目标集群上 runner pod 已拉过同镜像，Job 启动零拉取。
FROM ubuntu:22.04
# apt 源可替换后端：默认华为云镜像（境外官方源在云上节点不可达/极慢）；
# APT_MIRROR 取不含 scheme 的地址（默认 mirrors.huaweicloud.com/ubuntu）；
# 需要官方源时 --build-arg APT_MIRROR=archive.ubuntu.com/ubuntu 覆盖。
ARG APT_MIRROR=mirrors.huaweicloud.com/ubuntu
# kubectl/helm 由 build.sh 在构建前 vendored 进上下文 .bin/（解析顺序：显式
# SDP_KUBECTL_BIN/SDP_HELM_BIN 指定路径 → 节点本地版本化缓存 → 下载落缓存），
# 本 Dockerfile 只 COPY 不下载——镜像构建对 dl.k8s.io/get.helm.sh 零网络依赖，
# 受限网络节点可稳定出包；版本钉死在 build.sh（SDP_KUBECTL_VERSION/
# SDP_HELM_VERSION），与 Dockerfile 解耦。路径用固定 .bin/<name>（不引
# TARGETARCH：该 ARG 依赖 frontend 自动注入，nerdctl+buildkitd 某些组合下
# 为空；build.sh 每次构建前按 arch 重新 staging、构建后清理，多架构互不残留）。
# 匹配串含 scheme 与路径、替换值保留 http://，避免生成无协议头或路径重复的行。
RUN sed -i -e "s|http://archive.ubuntu.com/ubuntu|http://${APT_MIRROR}|g" -e "s|http://security.ubuntu.com/ubuntu|http://${APT_MIRROR}|g" /etc/apt/sources.list \
    && apt-get update && apt-get install -y --no-install-recommends ca-certificates curl git \
    && rm -rf /var/lib/apt/lists/*
COPY .bin/kubectl /usr/local/bin/kubectl
COPY .bin/helm /usr/local/bin/helm
RUN chmod +x /usr/local/bin/kubectl /usr/local/bin/helm
ADD software-distribution-platform-runner.tar.gz /app/
WORKDIR /app/
ENTRYPOINT ["/app/software-distribution-platform-runner"]
