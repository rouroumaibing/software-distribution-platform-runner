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
# 工具二进制版本与官方下载源（dl.k8s.io / get.helm.sh 为两项目官方发布 CDN；
# 云上节点不可达时 --build-arg 覆盖，URL 拼形
# ${KUBECTL_BASE_URL}/release/<ver>/bin/linux/<arch>/kubectl）。
ARG KUBECTL_VERSION=v1.30.3
ARG KUBECTL_BASE_URL=https://dl.k8s.io
ARG HELM_VERSION=v3.14.4
ARG HELM_BASE_URL=https://get.helm.sh
# TARGETARCH 由 docker build --platform 自动注入（amd64/arm64）
ARG TARGETARCH
# 匹配串含 scheme 与路径、替换值保留 http://，避免生成无协议头或路径重复的行。
# 下载链 curl -fSLo：非 2xx/网络错误即失败退出（构建期 fail-fast，
# 不容静默缺二进制的镜像出包）。
RUN sed -i -e "s|http://archive.ubuntu.com/ubuntu|http://${APT_MIRROR}|g" -e "s|http://security.ubuntu.com/ubuntu|http://${APT_MIRROR}|g" /etc/apt/sources.list \
    && apt-get update && apt-get install -y --no-install-recommends ca-certificates curl git \
    && curl -fSLo /usr/local/bin/kubectl "${KUBECTL_BASE_URL}/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl" \
    && chmod +x /usr/local/bin/kubectl \
    && curl -fSLo /tmp/helm.tgz "${HELM_BASE_URL}/helm-${HELM_VERSION}-linux-${TARGETARCH}.tar.gz" \
    && tar -xzf /tmp/helm.tgz -C /tmp linux-${TARGETARCH}/helm && mv /tmp/linux-${TARGETARCH}/helm /usr/local/bin/helm \
    && rm -rf /tmp/helm.tgz /tmp/linux-${TARGETARCH} /var/lib/apt/lists/*
ADD software-distribution-platform-runner.tar.gz /app/
WORKDIR /app/
ENTRYPOINT ["/app/software-distribution-platform-runner"]
